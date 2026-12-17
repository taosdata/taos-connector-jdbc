/*
 * Copyright (c) 2026 TAOS Data, Inc.
 *
 * SPDX-License-Identifier: MIT
 *
 * Permission is hereby granted, free of charge, to any person obtaining a copy
 * of this software and associated documentation files (the "Software"), to deal
 * in the Software without restriction, including without limitation the rights
 * to use, copy, modify, merge, publish, distribute, sublicense, and/or sell
 * copies of the Software, and to permit persons to whom the Software is
 * furnished to do so, subject to the following conditions:
 *
 * The above copyright notice and this permission notice shall be included in
 * all copies or substantial portions of the Software.
 *
 * THE SOFTWARE IS PROVIDED "AS IS", WITHOUT WARRANTY OF ANY KIND, EXPRESS OR
 * IMPLIED, INCLUDING BUT NOT LIMITED TO THE WARRANTIES OF MERCHANTABILITY,
 * FITNESS FOR A PARTICULAR PURPOSE AND NONINFRINGEMENT. IN NO EVENT SHALL THE
 * AUTHORS OR COPYRIGHT HOLDERS BE LIABLE FOR ANY CLAIM, DAMAGES OR OTHER
 * LIABILITY, WHETHER IN AN ACTION OF CONTRACT, TORT OR OTHERWISE, ARISING FROM,
 * OUT OF OR IN CONNECTION WITH THE SOFTWARE OR THE USE OR OTHER DEALINGS IN THE
 * SOFTWARE.
 */

package com.taosdata.jdbc.ws;

import com.taosdata.jdbc.AbstractConnection;
import com.taosdata.jdbc.TSDBError;
import com.taosdata.jdbc.TSDBErrorNumbers;
import com.taosdata.jdbc.common.ConnectionParam;
import com.taosdata.jdbc.enums.FieldBindType;
import com.taosdata.jdbc.utils.BlobUtil;
import com.taosdata.jdbc.utils.DateTimeUtils;
import com.taosdata.jdbc.ws.stmt2.Stmt2BindExecRequestBuilder;
import com.taosdata.jdbc.ws.stmt2.Stmt2ColumnBindSerializer;
import com.taosdata.jdbc.ws.stmt2.Stmt2ColumnFieldBuffer;
import com.taosdata.jdbc.ws.stmt2.Stmt2FieldMeta;
import com.taosdata.jdbc.ws.stmt2.Stmt2VariableWidthReuseHelper;
import com.taosdata.jdbc.ws.stmt2.Stmt2ChunkSizingUtil;
import com.taosdata.jdbc.ws.stmt2.entity.Field;
import com.taosdata.jdbc.ws.stmt2.entity.StmtInfo;
import com.taosdata.jdbc.ws.stmt2.entity.Stmt2PrepareResp;
import io.netty.buffer.ByteBuf;
import io.netty.buffer.ByteBufUtil;

import java.io.InputStream;
import java.io.Reader;
import java.math.BigDecimal;
import java.math.BigInteger;
import java.net.URL;
import java.sql.*;
import java.time.Instant;
import java.time.LocalDateTime;
import java.time.OffsetDateTime;
import java.time.ZoneId;
import java.time.ZonedDateTime;
import java.util.Arrays;
import java.util.Calendar;
import java.util.List;
import java.util.concurrent.atomic.AtomicInteger;

import static com.taosdata.jdbc.TSDBConstants.*;
import static com.taosdata.jdbc.utils.UnsignedDataUtils.toUnsignedLongBits;

public class WSColumnPreparedStatement extends WSRetryableStmt implements TSWSPreparedStatement {

    private final Stmt2FieldMeta[] fieldMetas;
    private final byte[] fixedWidths;
    private final int tbNameFieldIdx;
    private final int[] tagFieldIdxByOrdinal;
    private final int[] colFieldIdxByOrdinal;
    private Stmt2ColumnFieldBuffer[] columnBuffers;
    private Stmt2ColumnFieldBuffer.BufferSizeHints[] bufferSizeHints;
    private Stmt2ChunkSizingUtil.BufferSpec[] nextBufferSpecs;
    private int[] underuseStreaks;
    private final Stmt2ChunkSizingUtil.FieldBatchStats[] batchStats;
    private int expectedRowCount;
    private String pendingTableName;
    private boolean pendingTableNameSet;
    private final Object[] pendingTagValues;
    private final boolean[] pendingTagSet;

    public WSColumnPreparedStatement(Transport transport,
                                         ConnectionParam param,
                                         String database,
                                         AbstractConnection connection,
                                         String sql,
                                         Long instanceId,
                                         Stmt2PrepareResp prepareResp) {
        super(connection, param, database, transport, instanceId, new StmtInfo(prepareResp, sql),
                new AtomicInteger());

        List<Field> fields = stmtInfo.getFields();
        int n = fields != null ? fields.size() : 0;
        this.fieldMetas = new Stmt2FieldMeta[n];
        this.fixedWidths = new byte[n];
        for (int i = 0; i < n; i++) {
            fieldMetas[i] = Stmt2FieldMeta.fromField(fields.get(i));
            fixedWidths[i] = (byte) fieldMetas[i].fixedWidth();
        }
        this.tbNameFieldIdx = resolveTbNameFieldIdx(fieldMetas);
        this.tagFieldIdxByOrdinal = resolveFieldIndexesByBindType(
                fieldMetas, (byte) FieldBindType.TAOS_FIELD_TAG.getValue());
        this.colFieldIdxByOrdinal = resolveFieldIndexesByBindType(
                fieldMetas, (byte) FieldBindType.TAOS_FIELD_COL.getValue());
        this.nextBufferSpecs = new Stmt2ChunkSizingUtil.BufferSpec[n];
        this.underuseStreaks = new int[n];
        this.batchStats = initBatchStats(n);
        this.pendingTagValues = new Object[tagFieldIdxByOrdinal.length];
        this.pendingTagSet = new boolean[tagFieldIdxByOrdinal.length];
        this.columnBuffers = allocateColumnBuffers();
    }

    @Override
    public void setTableName(String name) throws SQLException {
        if (name == null || name.isEmpty()) {
            throw tableNameRequiredException();
        }
        tableNameParameterIndex();
        pendingTableName = name;
        pendingTableNameSet = true;
    }

    @Override
    public void setTagNull(int index, int type) throws SQLException {
        setPendingTag(index, null);
    }

    @Override
    public void setTagBoolean(int index, boolean value) {
        setTagUnchecked(index, value);
    }

    @Override
    public void setTagByte(int index, byte value) {
        setTagUnchecked(index, value);
    }

    @Override
    public void setTagShort(int index, short value) {
        setTagUnchecked(index, value);
    }

    @Override
    public void setTagInt(int index, int value) {
        setTagUnchecked(index, value);
    }

    @Override
    public void setTagLong(int index, long value) {
        setTagUnchecked(index, value);
    }

    @Override
    public void setTagBigInteger(int index, BigInteger value) throws SQLException {
        setPendingTag(index, value);
    }

    @Override
    public void setTagFloat(int index, float value) {
        setTagUnchecked(index, value);
    }

    @Override
    public void setTagDouble(int index, double value) {
        setTagUnchecked(index, value);
    }

    @Override
    public void setTagTimestamp(int index, long value) {
        setTagUnchecked(index, value);
    }

    @Override
    public void setTagTimestamp(int index, Timestamp value) {
        setTagUnchecked(index, value);
    }

    @Override
    public void setTagString(int index, String value) {
        setTagUnchecked(index, value);
    }

    @Override
    public void setTagVarbinary(int index, byte[] value) {
        setTagUnchecked(index, value);
    }

    @Override
    public void setTagGeometry(int index, byte[] value) {
        setTagUnchecked(index, value);
    }

    @Override
    public void setTagNString(int index, String value) {
        setTagUnchecked(index, value);
    }

    @Override
    public void setTagJson(int index, String value) {
        setTagUnchecked(index, value);
    }

    private static Stmt2ChunkSizingUtil.FieldBatchStats[] initBatchStats(int count) {
        Stmt2ChunkSizingUtil.FieldBatchStats[] stats = new Stmt2ChunkSizingUtil.FieldBatchStats[count];
        for (int i = 0; i < count; i++) {
            stats[i] = new Stmt2ChunkSizingUtil.FieldBatchStats();
        }
        return stats;
    }

    private void stageFixed(int paramIdx, long value) throws SQLException {
        Stmt2ColumnFieldBuffer buffer = requireNonTbNameBuffer(paramIdx);
        switch (fixedWidths[paramIdx]) {
            case 1:
                buffer.appendTinyInt((byte) value);
                break;
            case 2:
                buffer.appendSmallInt((short) value);
                break;
            case 4:
                buffer.appendFixed4Raw((int) value);
                break;
            case 8:
                buffer.appendFixed8Raw(value);
                break;
            default:
                throw new IllegalStateException("Not a fixed-width field at index " + paramIdx);
        }
    }

    private void stageVar(int paramIdx, byte[] bytes) throws SQLException {
        if (paramIdx == tbNameFieldIdx && (bytes == null || bytes.length == 0)) {
            throw tableNameRequiredException();
        }
        Stmt2ColumnFieldBuffer buffer = columnBuffer(paramIdx);
        if (paramIdx == tbNameFieldIdx) {
            buffer.appendTbNameBytes(bytes, bytes.length);
        } else {
            buffer.appendEncodedVar(bytes);
        }
        observeVarWidthWrite(paramIdx, bytes == null ? 0 : bytes.length);
    }

    private void stageString(int paramIdx, String value) throws SQLException {
        if (paramIdx == tbNameFieldIdx && (value == null || value.isEmpty())) {
            throw tableNameRequiredException();
        }
        int valueBytes = value == null ? 0 : ByteBufUtil.utf8Bytes(value);
        if (paramIdx == tbNameFieldIdx) {
            columnBuffer(paramIdx).appendTbName(value, valueBytes);
            observeVarWidthWrite(paramIdx, valueBytes);
            return;
        }
        columnBuffer(paramIdx).appendString(value, valueBytes);
        observeVarWidthWrite(paramIdx, valueBytes);
    }

    private void stageNull(int paramIdx) throws SQLException {
        if (paramIdx == tbNameFieldIdx) {
            throw tableNameRequiredException();
        }
        columnBuffer(paramIdx).appendNull();
        observeVarWidthWrite(paramIdx, 0);
    }

    private void observeVarWidthWrite(int paramIdx, int valueBytes) {
        if (!fieldMetas[paramIdx].isVariableWidth()) {
            return;
        }
        batchStats[paramIdx].recordValueBytes(valueBytes, valueBytes, 1);
    }

    private void stageTimestamp(int parameterIndex, long epochValue) throws SQLException {
        requireNonTbNameBuffer(parameterIndex - 1).appendTimestamp(epochValue);
    }

    private byte fieldType(int parameterIndex) {
        return fieldMetas[parameterIndex - 1].getFieldType();
    }

    @Override
    public void setBoolean(int parameterIndex, boolean x) throws SQLException {
        stageFixed(parameterIndex - 1, x ? 1L : 0L);
    }

    @Override
    public void setByte(int parameterIndex, byte x) throws SQLException {
        byte ft = fieldType(parameterIndex);
        if (ft == TSDB_DATA_TYPE_UTINYINT) {
            stageFixed(parameterIndex - 1, x & 0xFFL);
        } else {
            stageFixed(parameterIndex - 1, x);
        }
    }

    @Override
    public void setShort(int parameterIndex, short x) throws SQLException {
        byte ft = fieldType(parameterIndex);
        if (ft == TSDB_DATA_TYPE_UTINYINT) {
            if (x < 0 || x > MAX_UNSIGNED_BYTE) {
                throw TSDBError.createSQLException(
                        TSDBErrorNumbers.ERROR_INVALID_VARIABLE, "utinyint value is out of range");
            }
            stageFixed(parameterIndex - 1, x & 0xFFL);
        } else {
            stageFixed(parameterIndex - 1, x);
        }
    }

    @Override
    public void setInt(int parameterIndex, int x) throws SQLException {
        byte ft = fieldType(parameterIndex);
        if (ft == TSDB_DATA_TYPE_USMALLINT) {
            if (x < 0 || x > MAX_UNSIGNED_SHORT) {
                throw TSDBError.createSQLException(
                        TSDBErrorNumbers.ERROR_INVALID_VARIABLE, "usmallint value is out of range");
            }
            stageFixed(parameterIndex - 1, x & 0xFFFFL);
        } else {
            stageFixed(parameterIndex - 1, x);
        }
    }

    @Override
    public void setLong(int parameterIndex, long x) throws SQLException {
        byte ft = fieldType(parameterIndex);
        if (ft == TSDB_DATA_TYPE_UINT) {
            if (x < 0 || x > MAX_UNSIGNED_INT) {
                throw TSDBError.createSQLException(
                        TSDBErrorNumbers.ERROR_INVALID_VARIABLE, "uint value is out of range");
            }
            stageFixed(parameterIndex - 1, x & 0xFFFFFFFFL);
        } else {
            stageFixed(parameterIndex - 1, x);
        }
    }

    @Override
    public void setFloat(int parameterIndex, float x) throws SQLException {
        stageFixed(parameterIndex - 1, Float.floatToRawIntBits(x) & 0xFFFFFFFFL);
    }

    @Override
    public void setDouble(int parameterIndex, double x) throws SQLException {
        stageFixed(parameterIndex - 1, Double.doubleToRawLongBits(x));
    }

    @Override
    public void setTimestamp(int parameterIndex, Timestamp x) throws SQLException {
        if (x == null) {
            stageNull(parameterIndex - 1);
            return;
        }
        long ts = DateTimeUtils.toLong(DateTimeUtils.toInstant(x, this.param.getZoneId()), stmtInfo.getPrecision());
        stageTimestamp(parameterIndex, ts);
    }

    @Override
    public void setTimestamp(int parameterIndex, Timestamp x, Calendar cal) throws SQLException {
        if (x == null) {
            stageNull(parameterIndex - 1);
            return;
        }
        Instant instant = DateTimeUtils.toInstant(x, cal);
        long ts = DateTimeUtils.toLong(instant, stmtInfo.getPrecision());
        stageTimestamp(parameterIndex, ts);
    }

    @Override
    public void setDate(int parameterIndex, Date x) throws SQLException {
        if (x == null) {
            stageNull(parameterIndex - 1);
            return;
        }
        setTimestamp(parameterIndex, new Timestamp(x.getTime()));
    }

    @Override
    public void setTime(int parameterIndex, Time x) throws SQLException {
        if (x == null) {
            stageNull(parameterIndex - 1);
            return;
        }
        setTimestamp(parameterIndex, new Timestamp(x.getTime()));
    }

    @Override
    public void setString(int parameterIndex, String x) throws SQLException {
        int idx = parameterIndex - 1;
        if (idx == tbNameFieldIdx && x == null) {
            throw TSDBError.createSQLException(
                    TSDBErrorNumbers.ERROR_INVALID_VARIABLE, "table name can't be null");
        }
        stageString(idx, x);
    }

    @Override
    public void setNString(int parameterIndex, String x) throws SQLException {
        int idx = parameterIndex - 1;
        if (idx == tbNameFieldIdx && x == null) {
            throw TSDBError.createSQLException(
                    TSDBErrorNumbers.ERROR_INVALID_VARIABLE, "table name can't be null");
        }
        stageString(idx, x);
    }

    @Override
    public void setBytes(int parameterIndex, byte[] x) throws SQLException {
        int idx = parameterIndex - 1;
        if (idx == tbNameFieldIdx && x == null) {
            throw TSDBError.createSQLException(
                    TSDBErrorNumbers.ERROR_INVALID_VARIABLE, "table name can't be null");
        }
        stageVar(idx, x);
    }

    @Override
    public void setBigDecimal(int parameterIndex, BigDecimal x) throws SQLException {
        if (x == null) {
            stageNull(parameterIndex - 1);
            return;
        }
        stageString(parameterIndex - 1, x.toPlainString());
    }

    @Override
    public void setBlob(int parameterIndex, Blob x) throws SQLException {
        checkBlobSupport();
        if (x == null) {
            stageNull(parameterIndex - 1);
            return;
        }
        stageVar(parameterIndex - 1, x.getBytes(1, (int) x.length()));
    }

    @Override
    public void setBlob(int parameterIndex, InputStream inputStream, long length) throws SQLException {
        checkBlobSupport();
        stageVar(parameterIndex - 1, BlobUtil.getFromInputStream(inputStream, length));
    }

    @Override
    public void setBlob(int parameterIndex, InputStream inputStream) throws SQLException {
        checkBlobSupport();
        stageVar(parameterIndex - 1, BlobUtil.getFromInputStream(inputStream));
    }

    @Override
    public void setNull(int parameterIndex, int sqlType) throws SQLException {
        stageNull(parameterIndex - 1);
    }

    @Override
    public void setNull(int parameterIndex, int sqlType, String typeName) throws SQLException {
        stageNull(parameterIndex - 1);
    }

    @Override
    public void setObject(int parameterIndex, Object x, int targetSqlType) throws SQLException {
        if (x == null) {
            setNull(parameterIndex, targetSqlType);
            return;
        }
        switch (targetSqlType) {
            case Types.BOOLEAN:
                if (x instanceof Boolean) {
                    setBoolean(parameterIndex, (Boolean) x);
                } else if (x instanceof Number) {
                    setBoolean(parameterIndex, ((Number) x).intValue() != 0);
                } else {
                    throw new SQLException("Invalid type for boolean: " + x.getClass().getName());
                }
                break;
            case Types.TINYINT:
                if (x instanceof Number) {
                    setByte(parameterIndex, ((Number) x).byteValue());
                } else if (x instanceof Boolean) {
                    setByte(parameterIndex, (byte) ((Boolean) x ? 1 : 0));
                } else {
                    throw new SQLException("Invalid type for byte: " + x.getClass().getName());
                }
                break;
            case Types.SMALLINT:
                if (x instanceof Number) {
                    setShort(parameterIndex, ((Number) x).shortValue());
                } else if (x instanceof Boolean) {
                    setShort(parameterIndex, (short) ((Boolean) x ? 1 : 0));
                } else {
                    throw new SQLException("Invalid type for short: " + x.getClass().getName());
                }
                break;
            case Types.INTEGER:
                if (x instanceof Number) {
                    setInt(parameterIndex, ((Number) x).intValue());
                } else if (x instanceof Boolean) {
                    setInt(parameterIndex, (Boolean) x ? 1 : 0);
                } else {
                    throw new SQLException("Invalid type for int: " + x.getClass().getName());
                }
                break;
            case Types.BIGINT:
                if (x instanceof Number) {
                    setLong(parameterIndex, ((Number) x).longValue());
                } else if (x instanceof Boolean) {
                    setLong(parameterIndex, (Boolean) x ? 1 : 0);
                } else {
                    throw new SQLException("Invalid type for long: " + x.getClass().getName());
                }
                break;
            case Types.FLOAT:
                if (x instanceof Number) {
                    setFloat(parameterIndex, ((Number) x).floatValue());
                } else if (x instanceof Boolean) {
                    setFloat(parameterIndex, (Boolean) x ? 1 : 0);
                } else {
                    throw new SQLException("Invalid type for float: " + x.getClass().getName());
                }
                break;
            case Types.DOUBLE:
                if (x instanceof Number) {
                    setDouble(parameterIndex, ((Number) x).doubleValue());
                } else if (x instanceof Boolean) {
                    setDouble(parameterIndex, (Boolean) x ? 1 : 0);
                } else {
                    throw new SQLException("Invalid type for double: " + x.getClass().getName());
                }
                break;
            case Types.TIMESTAMP:
                if (x instanceof Timestamp) {
                    setTimestamp(parameterIndex, (Timestamp) x);
                } else if (x instanceof Date) {
                    setDate(parameterIndex, (Date) x);
                } else if (x instanceof Time) {
                    setTime(parameterIndex, (Time) x);
                } else if (x instanceof LocalDateTime) {
                    LocalDateTime ldt = (LocalDateTime) x;
                    ZoneId zoneId = param.getZoneId();
                    if (zoneId == null) {
                        setTimestamp(parameterIndex, Timestamp.valueOf(ldt));
                    } else {
                        ZonedDateTime zdt = ldt.atZone(zoneId);
                        long ts = DateTimeUtils.toLong(zdt.toInstant(), stmtInfo.getPrecision());
                        stageTimestamp(parameterIndex, ts);
                    }
                } else if (x instanceof Instant) {
                    stageTimestamp(parameterIndex,
                            DateTimeUtils.toLong((Instant) x, stmtInfo.getPrecision()));
                } else if (x instanceof ZonedDateTime) {
                    stageTimestamp(parameterIndex,
                            DateTimeUtils.toLong((ZonedDateTime) x, stmtInfo.getPrecision()));
                } else if (x instanceof OffsetDateTime) {
                    stageTimestamp(parameterIndex,
                            DateTimeUtils.toLong((OffsetDateTime) x, stmtInfo.getPrecision()));
                } else {
                    throw new SQLException("Invalid type for timestamp: " + x.getClass().getName());
                }
                break;
            case Types.VARCHAR:
            case Types.NCHAR:
            case Types.BINARY:
            case Types.VARBINARY:
            case Types.OTHER:
                if (x instanceof byte[]) {
                    setBytes(parameterIndex, (byte[]) x);
                } else if (x instanceof String) {
                    setString(parameterIndex, (String) x);
                } else {
                    throw new SQLException("Invalid type for binary: " + x.getClass().getName());
                }
                break;
            case Types.BLOB:
                if (x instanceof byte[]) {
                    setBytes(parameterIndex, (byte[]) x);
                } else if (x instanceof Blob) {
                    setBytes(parameterIndex, ((Blob) x).getBytes(1, (int) ((Blob) x).length()));
                } else {
                    throw new SQLException("Invalid type for blob: " + x.getClass().getName());
                }
                break;
            case Types.DECIMAL:
                if (x instanceof BigDecimal) {
                    setBigDecimal(parameterIndex, (BigDecimal) x);
                } else {
                    throw new SQLException("Invalid type for decimal: " + x.getClass().getName());
                }
                break;
            default:
                throw new SQLException("unsupported type: " + targetSqlType);
        }
    }

    @Override
    public void setObject(int parameterIndex, Object x) throws SQLException {
        if (x == null) {
            stageNull(parameterIndex - 1);
            return;
        }
        if (x instanceof Boolean) {
            setBoolean(parameterIndex, (Boolean) x);
        } else if (x instanceof Byte) {
            setByte(parameterIndex, (Byte) x);
        } else if (x instanceof Short) {
            setShort(parameterIndex, (Short) x);
        } else if (x instanceof Integer) {
            setInt(parameterIndex, (Integer) x);
        } else if (x instanceof Long) {
            setLong(parameterIndex, (Long) x);
        } else if (x instanceof Float) {
            setFloat(parameterIndex, (Float) x);
        } else if (x instanceof Double) {
            setDouble(parameterIndex, (Double) x);
        } else if (x instanceof String) {
            setString(parameterIndex, (String) x);
        } else if (x instanceof byte[]) {
            setBytes(parameterIndex, (byte[]) x);
        } else if (x instanceof Date) {
            setDate(parameterIndex, (Date) x);
        } else if (x instanceof Time) {
            setTime(parameterIndex, (Time) x);
        } else if (x instanceof Timestamp) {
            setTimestamp(parameterIndex, (Timestamp) x);
        } else if (x instanceof LocalDateTime) {
            ZoneId zoneId = param.getZoneId();
            if (zoneId == null) {
                setTimestamp(parameterIndex, Timestamp.valueOf((LocalDateTime) x));
            } else {
                ZonedDateTime zdt = ((LocalDateTime) x).atZone(zoneId);
                stageTimestamp(parameterIndex, DateTimeUtils.toLong(zdt.toInstant(), stmtInfo.getPrecision()));
            }
        } else if (x instanceof Instant) {
            stageTimestamp(parameterIndex, DateTimeUtils.toLong((Instant) x, stmtInfo.getPrecision()));
        } else if (x instanceof ZonedDateTime) {
            stageTimestamp(parameterIndex, DateTimeUtils.toLong((ZonedDateTime) x, stmtInfo.getPrecision()));
        } else if (x instanceof OffsetDateTime) {
            stageTimestamp(parameterIndex, DateTimeUtils.toLong((OffsetDateTime) x, stmtInfo.getPrecision()));
        } else if (x instanceof BigInteger) {
            stageFixed(parameterIndex - 1, toUnsignedLongBits((BigInteger) x));
        } else if (x instanceof Blob) {
            stageVar(parameterIndex - 1, ((Blob) x).getBytes(1, (int) ((Blob) x).length()));
        } else if (x instanceof BigDecimal) {
            stageString(parameterIndex - 1, ((BigDecimal) x).toPlainString());
        } else {
            throw new SQLException("Unsupported data type: " + x.getClass().getName());
        }
    }

    @Override
    public void setObject(int parameterIndex, Object x, int targetSqlType, int scaleOrLength) throws SQLException {
        throw TSDBError.createSQLException(TSDBErrorNumbers.ERROR_UNSUPPORTED_METHOD,
                "Method setObject(int parameterIndex, Object x, int targetSqlType, int scaleOrLength)"
                        + " not implemented");
    }

    @Override
    public void setAsciiStream(int parameterIndex, InputStream inputStream, int length) throws SQLException {
        throw TSDBError.createSQLException(TSDBErrorNumbers.ERROR_UNSUPPORTED_METHOD,
                "Method setAsciiStream(int parameterIndex, InputStream x, int length) not implemented");
    }

    @Override
    public void setUnicodeStream(int parameterIndex, InputStream inputStream, int length) throws SQLException {
        throw TSDBError.createSQLException(TSDBErrorNumbers.ERROR_UNSUPPORTED_METHOD,
                "Method setUnicodeStream(int parameterIndex, InputStream x, int length) not implemented");
    }

    @Override
    public void setBinaryStream(int parameterIndex, InputStream inputStream, int length) throws SQLException {
        throw TSDBError.createSQLException(TSDBErrorNumbers.ERROR_UNSUPPORTED_METHOD,
                "Method setBinaryStream(int parameterIndex, InputStream x, int length) not implemented");
    }

    @Override
    public void setCharacterStream(int parameterIndex, Reader reader, int length) throws SQLException {
        throw TSDBError.createSQLException(TSDBErrorNumbers.ERROR_UNSUPPORTED_METHOD,
                "Method setCharacterStream(int parameterIndex, Reader reader, int length) not implemented");
    }

    @Override
    public void setAsciiStream(int parameterIndex, InputStream inputStream, long length) throws SQLException {
        throw TSDBError.createSQLException(TSDBErrorNumbers.ERROR_UNSUPPORTED_METHOD,
                "Method setAsciiStream(int parameterIndex, InputStream x, long length) not implemented");
    }

    @Override
    public void setBinaryStream(int parameterIndex, InputStream inputStream, long length) throws SQLException {
        throw TSDBError.createSQLException(TSDBErrorNumbers.ERROR_UNSUPPORTED_METHOD,
                "Method setBinaryStream(int parameterIndex, InputStream x, long length) not implemented");
    }

    @Override
    public void setAsciiStream(int parameterIndex, InputStream inputStream) throws SQLException {
        throw TSDBError.createSQLException(TSDBErrorNumbers.ERROR_UNSUPPORTED_METHOD,
                "Method setAsciiStream(int parameterIndex, InputStream x) not implemented");
    }

    @Override
    public void setBinaryStream(int parameterIndex, InputStream inputStream) throws SQLException {
        throw TSDBError.createSQLException(TSDBErrorNumbers.ERROR_UNSUPPORTED_METHOD,
                "Method setBinaryStream(int parameterIndex, InputStream x) not implemented");
    }

    @Override
    public void setCharacterStream(int parameterIndex, Reader reader, long length) throws SQLException {
        throw TSDBError.createSQLException(TSDBErrorNumbers.ERROR_UNSUPPORTED_METHOD,
                "Method setCharacterStream(int parameterIndex, Reader reader, long length) not implemented");
    }

    @Override
    public void setCharacterStream(int parameterIndex, Reader reader) throws SQLException {
        throw TSDBError.createSQLException(TSDBErrorNumbers.ERROR_UNSUPPORTED_METHOD,
                "Method setCharacterStream(int parameterIndex, Reader reader) not implemented");
    }

    @Override
    public void setNCharacterStream(int parameterIndex, Reader value, long length) throws SQLException {
        throw TSDBError.createSQLException(TSDBErrorNumbers.ERROR_UNSUPPORTED_METHOD,
                "Method setNCharacterStream(int parameterIndex, Reader value, long length) not implemented");
    }

    @Override
    public void setNCharacterStream(int parameterIndex, Reader value) throws SQLException {
        throw TSDBError.createSQLException(TSDBErrorNumbers.ERROR_UNSUPPORTED_METHOD,
                "Method setNCharacterStream(int parameterIndex, Reader value) not implemented");
    }

    @Override
    public void setClob(int parameterIndex, Clob x) throws SQLException {
        throw TSDBError.createSQLException(TSDBErrorNumbers.ERROR_UNSUPPORTED_METHOD,
                "Method setClob(int parameterIndex, Clob x) not implemented");
    }

    @Override
    public void setClob(int parameterIndex, Reader reader, long length) throws SQLException {
        throw TSDBError.createSQLException(TSDBErrorNumbers.ERROR_UNSUPPORTED_METHOD,
                "Method setClob(int parameterIndex, Reader reader, long length) not implemented");
    }

    @Override
    public void setClob(int parameterIndex, Reader reader) throws SQLException {
        throw TSDBError.createSQLException(TSDBErrorNumbers.ERROR_UNSUPPORTED_METHOD,
                "Method setClob(int parameterIndex, Reader reader) not implemented");
    }

    @Override
    public void setNClob(int parameterIndex, NClob value) throws SQLException {
        throw TSDBError.createSQLException(TSDBErrorNumbers.ERROR_UNSUPPORTED_METHOD,
                "Method setNClob(int parameterIndex, NClob value) not implemented");
    }

    @Override
    public void setNClob(int parameterIndex, Reader reader, long length) throws SQLException {
        throw TSDBError.createSQLException(TSDBErrorNumbers.ERROR_UNSUPPORTED_METHOD,
                "Method setNClob(int parameterIndex, Reader reader, long length) not implemented");
    }

    @Override
    public void setNClob(int parameterIndex, Reader reader) throws SQLException {
        throw TSDBError.createSQLException(TSDBErrorNumbers.ERROR_UNSUPPORTED_METHOD,
                "Method setNClob(int parameterIndex, Reader reader) not implemented");
    }

    @Override
    public void setDate(int parameterIndex, Date date, Calendar cal) throws SQLException {
        throw TSDBError.createSQLException(TSDBErrorNumbers.ERROR_UNSUPPORTED_METHOD,
                "Method setDate(int parameterIndex, Date x, Calendar cal) not implemented");
    }

    @Override
    public void setTime(int parameterIndex, Time time, Calendar cal) throws SQLException {
        throw TSDBError.createSQLException(TSDBErrorNumbers.ERROR_UNSUPPORTED_METHOD,
                "Method setTime(int parameterIndex, Time x, Calendar cal) not implemented");
    }

    @Override
    public void clearParameters() throws SQLException {
        if (isClosed()) {
            throw TSDBError.createSQLException(TSDBErrorNumbers.ERROR_STATEMENT_CLOSED);
        }
        if (hasUnbatchedParameters()) {
            throw TSDBError.createSQLException(TSDBErrorNumbers.ERROR_UNSUPPORTED_METHOD,
                    "clearParameters is not supported with unbatched parameters in column mode; "
                            + "use clearBatch to discard the entire batch and bindings");
        }
    }

    @Override
    public void addBatch() throws SQLException {
        if (isClosed()) {
            throw TSDBError.createSQLException(TSDBErrorNumbers.ERROR_STATEMENT_CLOSED);
        }
        expectedRowCount++;
    }

    @Override
    public void clearBatch() throws SQLException {
        if (isClosed()) {
            throw TSDBError.createSQLException(TSDBErrorNumbers.ERROR_STATEMENT_CLOSED);
        }
        resetFastState();
    }

    @Override
    public int[] executeBatch() throws SQLException {
        if (isClosed()) {
            throw TSDBError.createSQLException(TSDBErrorNumbers.ERROR_STATEMENT_CLOSED);
        }
        checkBatchRowCountsOrReset();
        int affected = executeInsertImpl();
        int[] result = new int[affected];
        Arrays.fill(result, SUCCESS_NO_INFO);
        return result;
    }

    @Override
    public boolean execute() throws SQLException {
        if (isClosed()) {
            throw TSDBError.createSQLException(TSDBErrorNumbers.ERROR_STATEMENT_CLOSED);
        }
        executeUpdate();
        return false;
    }

    @Override
    public ResultSet executeQuery() throws SQLException {
        throw TSDBError.createSQLException(TSDBErrorNumbers.ERROR_INVALID_VARIABLE,
                "WSColumnPreparedStatement only supports insert; use TSWSPreparedStatement for queries");
    }

    @Override
    public int executeUpdate() throws SQLException {
        if (isClosed()) {
            throw TSDBError.createSQLException(TSDBErrorNumbers.ERROR_STATEMENT_CLOSED);
        }
        if (!stmtInfo.isInsert()) {
            throw TSDBError.createSQLException(
                    TSDBErrorNumbers.ERROR_INVALID_VARIABLE, "The insert SQL must be prepared.");
        }
        if (stmtInfo.getFields() == null || stmtInfo.getFields().isEmpty()) {
            return this.executeUpdate(stmtInfo.getSql());
        }
        checkSingleExecuteRowCountsOrReset();
        return executeInsertImpl();
    }

    @Override
    public ResultSetMetaData getMetaData() throws SQLException {
        if (this.getResultSet() == null) {
            return null;
        }
        return getResultSet().getMetaData();
    }

    @Override
    public ParameterMetaData getParameterMetaData() throws SQLException {
        if (isClosed()) {
            throw TSDBError.createSQLException(TSDBErrorNumbers.ERROR_STATEMENT_CLOSED);
        }
        return new WSParameterMetaData(stmtInfo.isInsert(), stmtInfo.getFields(),
                stmtInfo.getColTypeList());
    }

    @Override
    public void setInt(int columnIndex, List<Integer> list) throws SQLException {
        bindColumnList(columnIndex, list, this::setInt);
    }

    @Override
    public void setFloat(int columnIndex, List<Float> list) throws SQLException {
        bindColumnList(columnIndex, list, this::setFloat);
    }

    @Override
    public void setTimestamp(int columnIndex, List<Long> list) throws SQLException {
        bindColumnList(columnIndex, list, this::stageTimestamp);
    }

    @Override
    public void setLong(int columnIndex, List<Long> list) throws SQLException {
        bindColumnList(columnIndex, list, this::setLong);
    }

    @Override
    public void setBigInteger(int columnIndex, List<BigInteger> list) throws SQLException {
        bindColumnList(columnIndex, list, this::setObject);
    }

    @Override
    public void setBigDecimal(int columnIndex, List<BigDecimal> list) throws SQLException {
        bindColumnList(columnIndex, list, this::setBigDecimal);
    }

    @Override
    public void setDouble(int columnIndex, List<Double> list) throws SQLException {
        bindColumnList(columnIndex, list, this::setDouble);
    }

    @Override
    public void setBoolean(int columnIndex, List<Boolean> list) throws SQLException {
        bindColumnList(columnIndex, list, this::setBoolean);
    }

    @Override
    public void setByte(int columnIndex, List<Byte> list) throws SQLException {
        bindColumnList(columnIndex, list, this::setByte);
    }

    @Override
    public void setShort(int columnIndex, List<Short> list) throws SQLException {
        bindColumnList(columnIndex, list, this::setShort);
    }

    @Override
    public void setString(int columnIndex, List<String> list, int size) throws SQLException {
        bindColumnList(columnIndex, list, this::setString);
    }

    @Override
    public void setVarbinary(int columnIndex, List<byte[]> list, int size) throws SQLException {
        bindColumnList(columnIndex, list, this::setBytes);
    }

    @Override
    public void setGeometry(int columnIndex, List<byte[]> list, int size) throws SQLException {
        bindColumnList(columnIndex, list, this::setBytes);
    }

    @Override
    public void setBlob(int columnIndex, List<Blob> list, int size) throws SQLException {
        bindColumnList(columnIndex, list, this::setBlob);
    }

    @Override
    public void setNString(int columnIndex, List<String> list, int size) throws SQLException {
        bindColumnList(columnIndex, list, this::setNString);
    }

    @Override
    public void columnDataAddBatch() throws SQLException {
        if (isClosed()) {
            throw TSDBError.createSQLException(TSDBErrorNumbers.ERROR_STATEMENT_CLOSED);
        }
        int rows = pendingColumnDataRows();
        if (rows <= 0) {
            throw new SQLException("No column data bound; call a column-data setter before columnDataAddBatch");
        }
        if (tbNameFieldIdx >= 0 && !pendingTableNameSet) {
            throw tableNameRequiredException();
        }
        for (int tagOrdinal = 0; tagOrdinal < tagFieldIdxByOrdinal.length; tagOrdinal++) {
            if (!pendingTagSet[tagOrdinal]) {
                throw new SQLException("Tag value not set at index " + tagOrdinal);
            }
        }
        for (int row = 0; row < rows; row++) {
            if (tbNameFieldIdx >= 0) {
                setString(tableNameParameterIndex(), pendingTableName);
            }
            for (int tagOrdinal = 0; tagOrdinal < tagFieldIdxByOrdinal.length; tagOrdinal++) {
                setObject(tagParameterIndex(tagOrdinal), pendingTagValues[tagOrdinal]);
            }
            addBatch();
        }
        clearPendingExtensionState();
    }

    @Override
    public void columnDataExecuteBatch() throws SQLException {
        executeBatch();
    }

    // Clean column buffers; invoked by the releaseServerResource() template.
    @Override
    protected void doReleaseServerResource() throws SQLException {
        releaseColumnBuffers();
        columnBuffers = null;
        bufferSizeHints = null;
        expectedRowCount = 0;
    }

    // Reset per-use state before returning to cache. Reuses the same buffer
    // recycling path as post-execute resets, preserving adaptive buffer sizing.
    @Override
    protected void resetForReuse() throws SQLException {
        resetFastState();
        affectedRows = -1;
    }

    private int executeInsertImpl() throws SQLException {
        ByteBuf rawBuf = null;
        try {
            rawBuf = Stmt2BindExecRequestBuilder.build(buildPayloadBuffer());
            this.affectedRows = 0;
            writeBlockWithRetrySync(rawBuf);
            this.affectedRows = batchInsertedRowsInner.getAndSet(0);
            updateNextBufferSpecsAfterSuccessfulBatch();
        } finally {
            resetFastState();
        }
        return this.affectedRows;
    }

    private void updateNextBufferSpecsAfterSuccessfulBatch() {
        Stmt2ChunkSizingUtil.BufferSpec[] resolvedSpecs = new Stmt2ChunkSizingUtil.BufferSpec[columnBuffers.length];
        int[] resolvedUnderuseStreaks = new int[underuseStreaks.length];
        for (int i = 0; i < columnBuffers.length; i++) {
            if (!fieldMetas[i].isVariableWidth()) {
                resolvedSpecs[i] = null;
                resolvedUnderuseStreaks[i] = 0;
                continue;
            }

            Stmt2ChunkSizingUtil.FieldBatchStats stats = batchStats[i];
            stats.setActiveChunksUsed(columnBuffers[i].activeReusableChunkCount());
            stats.setOverflowCount(columnBuffers[i].reusableOverflowCount());
            Stmt2ChunkSizingUtil.BufferSpec current = columnBuffers[i].currentReusableSpec();
            if (current == null) {
                current = Stmt2VariableWidthReuseHelper.resolveBufferSpec(nextBufferSpecs, i);
            }
            try {
                Stmt2VariableWidthReuseHelper.SizingDecision decision =
                        Stmt2VariableWidthReuseHelper.reactiveDecision(current, stats, underuseStreaks[i]);
                resolvedSpecs[i] = decision.getNextSpec();
                resolvedUnderuseStreaks[i] = decision.getNextUnderuseStreak();
            } catch (IllegalArgumentException ignored) {
                resolvedSpecs[i] = current;
                resolvedUnderuseStreaks[i] = 0;
            }
        }
        nextBufferSpecs = resolvedSpecs;
        underuseStreaks = resolvedUnderuseStreaks;
    }

    private Stmt2ColumnFieldBuffer[] allocateColumnBuffers() {
        Stmt2ColumnFieldBuffer[] buffers = new Stmt2ColumnFieldBuffer[fieldMetas.length];
        try {
            for (int i = 0; i < fieldMetas.length; i++) {
                if (fieldMetas[i].isVariableWidth()) {
                    Stmt2ChunkSizingUtil.BufferSpec spec =
                            Stmt2VariableWidthReuseHelper.resolveBufferSpec(nextBufferSpecs, i);
                    buffers[i] = Stmt2VariableWidthReuseHelper.createReusableVariableWidthBuffer(fieldMetas[i], spec);
                } else {
                    buffers[i] = new Stmt2ColumnFieldBuffer(
                            fieldMetas[i],
                            bufferSizeHints == null ? null : bufferSizeHints[i]);
                }
            }
            return buffers;
        } catch (Throwable t) {
            for (Stmt2ColumnFieldBuffer buffer : buffers) {
                if (buffer != null) {
                    buffer.release();
                }
            }
            throw t;
        }
    }

    private void resetFastState() {
        expectedRowCount = 0;
        clearPendingExtensionState();
        resetBatchStats();
        if (columnBuffers == null) {
            columnBuffers = allocateColumnBuffers();
            return;
        }
        try {
            for (int i = 0; i < columnBuffers.length; i++) {
                if (!fieldMetas[i].isVariableWidth()) {
                    columnBuffers[i].reset();
                    continue;
                }
                Stmt2ChunkSizingUtil.BufferSpec wanted =
                        Stmt2VariableWidthReuseHelper.resolveBufferSpec(nextBufferSpecs, i);
                if (Stmt2VariableWidthReuseHelper.bufferSpecsEqual(
                        columnBuffers[i].currentReusableSpec(), wanted)) {
                    columnBuffers[i].reset();
                } else {
                    Stmt2ColumnFieldBuffer previous = columnBuffers[i];
                    columnBuffers[i] = null;
                    if (previous != null) {
                        previous.release();
                    }
                    columnBuffers[i] = Stmt2VariableWidthReuseHelper.createReusableVariableWidthBuffer(
                            fieldMetas[i], wanted);
                }
            }
        } catch (Throwable t) {
            try {
                releaseColumnBuffers();
            } catch (Throwable releaseFailure) {
                t.addSuppressed(releaseFailure);
            } finally {
                columnBuffers = null;
            }
            throw t;
        }
    }

    private void resetBatchStats() {
        for (Stmt2ChunkSizingUtil.FieldBatchStats stat : batchStats) {
            if (stat != null) {
                stat.reset();
            }
        }
    }

    private void releaseColumnBuffers() {
        if (columnBuffers == null) {
            return;
        }
        for (Stmt2ColumnFieldBuffer columnBuffer : columnBuffers) {
            if (columnBuffer != null) {
                columnBuffer.release();
            }
        }
    }

    private Stmt2ColumnFieldBuffer.BufferSizeHints[] snapshotBufferSizeHints() {
        if (columnBuffers == null) {
            return null;
        }
        Stmt2ColumnFieldBuffer.BufferSizeHints[] hints =
                new Stmt2ColumnFieldBuffer.BufferSizeHints[columnBuffers.length];
        for (int i = 0; i < columnBuffers.length; i++) {
            hints[i] = columnBuffers[i].snapshotUsage();
        }
        return hints;
    }

    private int resolvedTableCount() throws SQLException {
        if (tbNameFieldIdx < 0) {
            return 1;
        }
        int tableCount = columnBuffers[tbNameFieldIdx].computeTableCount();
        if (expectedRowCount > 0 && tableCount <= 0) {
            throw tableNameRequiredException();
        }
        return tableCount;
    }

    private ByteBuf buildPayloadBuffer() throws SQLException {
        return Stmt2ColumnBindSerializer.serializeBuffer(columnBuffers, resolvedTableCount());
    }

    private void checkBatchRowCountsOrReset() throws SQLException {
        for (int i = 0; i < columnBuffers.length; i++) {
            int actual = columnBuffers[i].getRowCount();
            if (actual != expectedRowCount) {
                int expected = expectedRowCount;
                resetFastState();
                throw new SQLException(
                        "row count mismatch at column " + i + ": expected " + expected + ", got " + actual);
            }
        }
    }

    private void checkSingleExecuteRowCountsOrReset() throws SQLException {
        for (int i = 0; i < columnBuffers.length; i++) {
            int actual = columnBuffers[i].getRowCount();
            if (actual != 1) {
                resetFastState();
                throw new SQLException("row count mismatch at column " + i + ": expected 1, got " + actual);
            }
        }
    }

    private Stmt2ColumnFieldBuffer columnBuffer(int index) {
        return columnBuffers[index];
    }

    private Stmt2ColumnFieldBuffer requireNonTbNameBuffer(int index) throws SQLException {
        if (index == tbNameFieldIdx) {
            throw tableNameRequiredException();
        }
        return columnBuffers[index];
    }

    private SQLException tableNameRequiredException() {
        return new SQLException("Table name not set for row; call setString on the tbname parameter");
    }

    private int tableNameParameterIndex() throws SQLException {
        if (tbNameFieldIdx < 0) {
            throw TSDBError.createSQLException(
                    TSDBErrorNumbers.ERROR_INVALID_VARIABLE, "No table name field in prepared statement");
        }
        return tbNameFieldIdx + 1;
    }

    private int tagParameterIndex(int tagIndex) throws SQLException {
        if (tagIndex < 0 || tagIndex >= tagFieldIdxByOrdinal.length) {
            throw TSDBError.createSQLException(TSDBErrorNumbers.ERROR_PARAMETER_INDEX_OUT_RANGE);
        }
        return tagFieldIdxByOrdinal[tagIndex] + 1;
    }

    private int columnDataParameterIndex(int columnIndex) throws SQLException {
        if (columnIndex < 0 || columnIndex >= colFieldIdxByOrdinal.length) {
            throw TSDBError.createSQLException(TSDBErrorNumbers.ERROR_PARAMETER_INDEX_OUT_RANGE);
        }
        return colFieldIdxByOrdinal[columnIndex] + 1;
    }

    private void setPendingTag(int tagIndex, Object value) throws SQLException {
        tagParameterIndex(tagIndex);
        pendingTagValues[tagIndex] = value;
        pendingTagSet[tagIndex] = true;
    }

    private void setTagUnchecked(int tagIndex, Object value) {
        try {
            setPendingTag(tagIndex, value);
        } catch (SQLException e) {
            throw new IllegalArgumentException("Failed to bind tag at index " + tagIndex, e);
        }
    }

    private <T> void bindColumnList(int columnIndex, List<T> list, ColumnValueBinder<T> binder) throws SQLException {
        if (list == null) {
            throw new SQLException("Column data list must not be null");
        }
        int parameterIndex = columnDataParameterIndex(columnIndex);
        for (T value : list) {
            if (value == null) {
                stageNull(parameterIndex - 1);
            } else {
                binder.bind(parameterIndex, value);
            }
        }
    }

    private boolean hasUnbatchedParameters() {
        if (pendingTableNameSet) {
            return true;
        }
        for (boolean tagSet : pendingTagSet) {
            if (tagSet) {
                return true;
            }
        }
        for (Stmt2ColumnFieldBuffer buffer : columnBuffers) {
            if (buffer.getRowCount() != expectedRowCount) {
                return true;
            }
        }
        return false;
    }

    private int pendingColumnDataRows() throws SQLException {
        if (colFieldIdxByOrdinal.length == 0) {
            throw new SQLException("No data columns in prepared statement");
        }
        int rows = -1;
        for (int fieldIndex : colFieldIdxByOrdinal) {
            int appendedRows = columnBuffers[fieldIndex].getRowCount() - expectedRowCount;
            if (appendedRows < 0) {
                throw new SQLException("Column data row count is behind current batch at field " + fieldIndex);
            }
            if (rows < 0) {
                rows = appendedRows;
            } else if (rows != appendedRows) {
                throw new SQLException("column data row count mismatch at field " + fieldIndex
                        + ": expected " + rows + ", got " + appendedRows);
            }
        }
        return rows;
    }

    private void clearPendingExtensionState() {
        pendingTableName = null;
        pendingTableNameSet = false;
        Arrays.fill(pendingTagValues, null);
        Arrays.fill(pendingTagSet, false);
    }

    @FunctionalInterface
    private interface ColumnValueBinder<T> {
        void bind(int parameterIndex, T value) throws SQLException;
    }

    private static int resolveTbNameFieldIdx(Stmt2FieldMeta[] metas) {
        int tbIdx = -1;
        for (int i = 0; i < metas.length; i++) {
            if (metas[i].getBindType() == (byte) FieldBindType.TAOS_FIELD_TBNAME.getValue()) {
                tbIdx = i;
            }
        }
        return tbIdx;
    }

    private static int[] resolveFieldIndexesByBindType(Stmt2FieldMeta[] metas, byte bindType) {
        int count = 0;
        for (Stmt2FieldMeta meta : metas) {
            if (meta.getBindType() == bindType) {
                count++;
            }
        }
        int[] indexes = new int[count];
        int ordinal = 0;
        for (int i = 0; i < metas.length; i++) {
            if (metas[i].getBindType() == bindType) {
                indexes[ordinal++] = i;
            }
        }
        return indexes;
    }

    int getExpectedRowCount() {
        return expectedRowCount;
    }

    Stmt2ColumnFieldBuffer getColumnBuffer(int fieldIndex) {
        return columnBuffers[fieldIndex];
    }

    int getTbNameFieldIdx() {
        return tbNameFieldIdx;
    }

    @Override
    public void setArray(int parameterIndex, Array array) throws SQLException {
        throw TSDBError.createSQLException(TSDBErrorNumbers.ERROR_UNSUPPORTED_METHOD,
                "Method setArray(int parameterIndex, Array x) not implemented");
    }

    @Override
    public void setRef(int parameterIndex, Ref ref) throws SQLException {
        throw TSDBError.createSQLException(TSDBErrorNumbers.ERROR_UNSUPPORTED_METHOD,
                "Method setRef(int parameterIndex, Ref x) not implemented");
    }

    @Override
    public void setRowId(int parameterIndex, RowId rowId) throws SQLException {
        throw TSDBError.createSQLException(TSDBErrorNumbers.ERROR_UNSUPPORTED_METHOD,
                "Method setRowId(int parameterIndex, RowId x) not implemented");
    }

    @Override
    public void setSQLXML(int parameterIndex, SQLXML sqlxml) throws SQLException {
        throw TSDBError.createSQLException(TSDBErrorNumbers.ERROR_UNSUPPORTED_METHOD,
                "Method setSQLXML(int parameterIndex, SQLXML xmlObject) not implemented");
    }

    @Override
    public void setURL(int parameterIndex, URL url) throws SQLException {
        throw TSDBError.createSQLException(TSDBErrorNumbers.ERROR_UNSUPPORTED_METHOD,
                "Method setURL(int parameterIndex, URL x) not implemented");
    }

    @Override
    public void addBatch(String sql) throws SQLException {
        if (isClosed()) {
            throw TSDBError.createSQLException(TSDBErrorNumbers.ERROR_STATEMENT_CLOSED);
        }
        throw TSDBError.createSQLException(TSDBErrorNumbers.ERROR_UNSUPPORTED_METHOD);
    }
}
