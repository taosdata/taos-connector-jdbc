package com.taosdata.jdbc.ws;

import com.taosdata.jdbc.TSDBErrorNumbers;
import com.taosdata.jdbc.common.ConnectionParam;
import com.taosdata.jdbc.enums.FieldBindType;
import com.taosdata.jdbc.enums.WSFunction;
import com.taosdata.jdbc.ws.entity.Action;
import com.taosdata.jdbc.ws.entity.Request;
import com.taosdata.jdbc.ws.entity.Response;
import com.taosdata.jdbc.ws.stmt2.entity.Field;
import com.taosdata.jdbc.ws.stmt2.entity.Stmt2ExecResp;
import com.taosdata.jdbc.ws.stmt2.entity.Stmt2PrepareResp;
import com.taosdata.jdbc.ws.stmt2.entity.Stmt2Resp;
import io.netty.buffer.ByteBuf;
import org.junit.Test;

import java.sql.SQLException;
import java.util.Arrays;
import java.util.Collections;

import static com.taosdata.jdbc.TSDBConstants.TSDB_DATA_TYPE_BINARY;
import static com.taosdata.jdbc.TSDBConstants.TSDB_DATA_TYPE_TIMESTAMP;
import static org.junit.Assert.assertEquals;
import static org.junit.Assert.assertThrows;
import static org.junit.Assert.assertTrue;
import static org.mockito.Mockito.mock;

public class WSEWLastErrorTest {
    @Test(timeout = 10000)
    public void reportsWriteFailureBetweenSuccessfulBatches() throws SQLException {
        try (WSEWPreparedStatement stmt = newStatement(2)) {
            addRows(stmt, "d1", "d1", "d1");
            assertWriteError(stmt, 2, "write rejected");
        }
    }

    @Test(timeout = 10000)
    public void reportsSerializationFailureBeforeSuccessfulBatches() throws SQLException {
        try (WSEWPreparedStatement stmt = newStatement(0)) {
            addRows(stmt, "", "d1", "d1");
            assertWriteError(stmt, 2, "table name is empty");
        }
    }

    @Test(timeout = 10000)
    public void latestFailureReplacesPreviousFailure() throws SQLException {
        try (WSEWPreparedStatement stmt = newStatement(1)) {
            addRows(stmt, "d1", "", "d1");
            assertWriteError(stmt, 1, "table name is empty");
        }
    }

    @Test(timeout = 10000)
    public void executeUpdateClearsReportedErrorForNextWrite() throws SQLException {
        try (WSEWPreparedStatement stmt = newStatement(1)) {
            addRows(stmt, "d1");
            assertWriteError(stmt, 0, "write rejected");
            addRows(stmt, "d1");
            assertEquals(1, stmt.executeUpdate());
        }
    }

    private static void assertWriteError(WSEWPreparedStatement stmt, int inserted, String message) {
        SQLException error = assertThrows(SQLException.class, stmt::executeUpdate);
        assertEquals(TSDBErrorNumbers.ERROR_FW_WRITE_ERROR, error.getErrorCode());
        assertTrue(error.getMessage(), error.getMessage().startsWith("InsertedRows: " + inserted + ","));
        assertTrue(error.getMessage(), error.getMessage().contains(message));
    }

    private static void addRows(WSEWPreparedStatement stmt, String... tables) throws SQLException {
        long timestamp = 1700000000000L;
        for (String table : tables) {
            stmt.setString(1, table);
            stmt.setLong(2, timestamp++);
            stmt.addBatch();
        }
    }

    private static WSEWPreparedStatement newStatement(int rejectedExecution) throws SQLException {
        ConnectionParam param = new ConnectionParam.Builder(Collections.emptyList())
                .setBackendWriteThreadNum(1).setBatchSizeByRow(1).setCacheSizeByRow(10).setRetryTimes(1).build();
        Field table = new Field();
        table.setBindType((byte) FieldBindType.TAOS_FIELD_TBNAME.getValue());
        table.setFieldType((byte) TSDB_DATA_TYPE_BINARY);
        Field timestamp = new Field();
        timestamp.setBindType((byte) FieldBindType.TAOS_FIELD_COL.getValue());
        timestamp.setFieldType((byte) TSDB_DATA_TYPE_TIMESTAMP);
        Stmt2PrepareResp prepared = new Stmt2PrepareResp();
        prepared.setInsert(true);
        prepared.setStmtId(1L);
        prepared.setFields(Arrays.asList(table, timestamp));
        prepared.setFieldsCount(2);

        Transport transport = new Transport(WSFunction.WS, param, new InFlightRequest(2)) {
            private int executions;

            @Override
            public boolean isConnected() {
                return false;
            }

            @Override
            public Response send(Request request, boolean resend, long timeout) {
                if (Action.STMT2_INIT.getAction().equals(request.getAction())) {
                    Stmt2Resp init = new Stmt2Resp();
                    init.setStmtId(1L);
                    return init;
                }
                if (Action.STMT2_PREPARE.getAction().equals(request.getAction())) {
                    return prepared;
                }
                assertEquals(Action.STMT2_EXEC.getAction(), request.getAction());
                Stmt2ExecResp result = new Stmt2ExecResp();
                if (++executions == rejectedExecution) {
                    result.setCode(0x2603);
                    result.setMessage("write rejected");
                } else {
                    result.setAffected(1);
                }
                return result;
            }

            @Override
            public Response send(String action, long reqId, ByteBuf buffer, boolean resend, long timeout) {
                buffer.release();
                return new Stmt2Resp();
            }
        };
        return new WSEWPreparedStatement(transport, param, "test", mock(WSConnection.class),
                "INSERT INTO ? VALUES (?)", 1L, prepared);
    }
}
