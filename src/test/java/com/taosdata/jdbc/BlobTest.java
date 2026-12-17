/*
 * Copyright (c) 2025 TAOS Data, Inc.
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

package com.taosdata.jdbc;

import com.taosdata.jdbc.utils.SpecifyAddress;
import com.taosdata.jdbc.utils.StringUtils;
import com.taosdata.jdbc.utils.TestEnvUtil;
import com.taosdata.jdbc.utils.TestUtils;
import org.junit.*;

import java.sql.*;
import java.util.Properties;

public class BlobTest {
    static final String HOST = TestEnvUtil.getHost();
    static final String DB_NAME = TestUtils.camelToSnake(BlobTest.class);
    static final String TABLE_NATIVE = "blob_noraml";
    static Connection connection;
    static Statement statement;

    static final String TEST_STR = "20160601";
    static final byte[] expectedArray = StringUtils.hexToBytes(TEST_STR);

    @BeforeClass
    public static void checkEnvironment() {
        TestUtils.runInMain();
    }
    @Test
    public void testInsert() throws Exception {
        statement.executeUpdate("insert into subt_a using " + DB_NAME + "." + TABLE_NATIVE + "  tags( \"123456abcdef\")  values(now, \"\\x" + TEST_STR + "\")");
        ResultSet resultSet = statement.executeQuery("select c1, t1 from " + DB_NAME + "." + TABLE_NATIVE);
        resultSet.next();
        Assert.assertArrayEquals(expectedArray, resultSet.getBytes(1));
        resultSet.close();
    }

    @Test
    public void testInsertNull() throws Exception {
        statement.executeUpdate("insert into subt_a using " + DB_NAME + "." + TABLE_NATIVE + "  tags( \"123456abcdef\")  values(now, NULL)");
        ResultSet resultSet = statement.executeQuery("select c1, t1 from " + DB_NAME + "." + TABLE_NATIVE);
        resultSet.next();
        Assert.assertArrayEquals(null, resultSet.getBytes(1));
        resultSet.close();
    }

    @Test
    public void testLargeBlob() throws Exception {
        // blob values larger than 65535 bytes must be read completely (4-byte length header)
        byte[] payload = new byte[100 * 1024];
        for (int i = 0; i < payload.length; i++) {
            payload[i] = (byte) ((i * 7 + 13) % 256);
        }
        StringBuilder hex = new StringBuilder(payload.length * 2);
        for (byte b : payload) {
            hex.append(String.format("%02x", b));
        }
        statement.executeUpdate("insert into subt_a using " + DB_NAME + "." + TABLE_NATIVE + "  tags( \"123456abcdef\")  values(now, \"\\x" + hex + "\")");
        ResultSet resultSet = statement.executeQuery("select c1 from " + DB_NAME + "." + TABLE_NATIVE + " order by ts desc");
        resultSet.next();
        Assert.assertArrayEquals(payload, resultSet.getBytes(1));
        resultSet.close();
    }

    @Test
    public void testShowCreateTableGetString() throws Exception {
        // a small DDL keeps the historical VARCHAR result column; getString decodes it
        // (the BLOB path is covered by testShowCreateTableLargeBlobGetString below)
        statement.executeUpdate("create table " + DB_NAME + ".ddl_t (ts timestamp, c1 blob)");
        ResultSet resultSet = statement.executeQuery("show create table " + DB_NAME + ".ddl_t");
        resultSet.next();
        String ddl = resultSet.getString(2);
        Assert.assertTrue("unexpected show create table output: " + ddl,
                ddl.startsWith("CREATE TABLE `ddl_t`"));
        resultSet.close();
    }

    @Test
    public void testShowCreateTableLargeBlobGetString() throws Exception {
        // a DDL longer than 65535 bytes is returned in a BLOB column (4-byte length
        // header); getString must decode the full text through the TDBlob branch
        int numCols = 1200;
        // 55-char column names: the DDL text is ~74KB (> 65535)
        StringBuilder padBuilder = new StringBuilder(50);
        for (int j = 0; j < 50; j++) {
            padBuilder.append('x');
        }
        String pad = padBuilder.toString();
        String[] colNames = new String[numCols];
        StringBuilder createSql = new StringBuilder("create table " + DB_NAME + ".ddl_big (ts timestamp");
        for (int i = 0; i < numCols; i++) {
            colNames[i] = String.format("c%04d_", i) + pad;
            createSql.append(", `").append(colNames[i]).append("` INT");
        }
        createSql.append(")");
        Assert.assertTrue("setup DDL should exceed 65535 bytes, got " + createSql.length(),
                createSql.length() > 65535);
        statement.executeUpdate(createSql.toString());

        // FULL suffix selects the BLOB result column; engines predating the
        // suffix reject the syntax, which the catch below turns into a skip.
        ResultSet resultSet;
        try {
            resultSet = statement.executeQuery("show create table " + DB_NAME + ".ddl_big FULL");
        } catch (SQLException e) {
            // TODO(#show-create-full): drop this skip once the FULL suffix lands in
            // the nightly engine tarball this test runs against.
            Assume.assumeTrue("engine does not support the FULL suffix yet", false);
            return;
        }
        resultSet.next();
        // The connector CI runs against the nightly main engine; until the engine
        // change that types this column as BLOB lands there, SHOW CREATE still
        // returns a VARCHAR column capped at 65535. Skip instead of failing:
        // the BLOB decode path is exercised once the engine supports it.
        Assume.assumeTrue("engine does not return SHOW CREATE as BLOB yet (pre-BLOB VARCHAR layout)",
                resultSet.getMetaData().getColumnType(2) == Types.BLOB);
        String ddl = resultSet.getString(2);
        Assert.assertTrue("unexpected show create table output head: " + ddl.substring(0, Math.min(60, ddl.length())),
                ddl.startsWith("CREATE TABLE `ddl_big`"));
        Assert.assertTrue("DDL should not be truncated at 65535, got " + ddl.length(),
                ddl.length() > 65535);
        Assert.assertTrue("DDL is missing the last column (truncated?)",
                ddl.contains("`" + colNames[numCols - 1] + "`"));
        resultSet.close();
    }

    @Before
    public void before() throws SQLException {
        String url = SpecifyAddress.getInstance().getJniUrl();
        if (url == null) {
            url = "jdbc:TAOS://" + HOST + ":" + TestEnvUtil.getJniPort() + "/?user=" + TestEnvUtil.getUser() + "&password=" + TestEnvUtil.getPassword();
        }
        Properties properties = new Properties();
        properties.setProperty(TSDBDriver.PROPERTY_KEY_LOCALE, "C");
        properties.setProperty(TSDBDriver.PROPERTY_KEY_CHARSET, "UTF-8");
        connection = DriverManager.getConnection(url, properties);
        statement = connection.createStatement();
        statement.executeUpdate("drop database if exists " + DB_NAME);
        statement.executeUpdate("create database if not exists " + DB_NAME);
        statement.executeUpdate("use " + DB_NAME);
        statement.executeUpdate("create table " + TABLE_NATIVE + " (ts timestamp, c1 blob)  tags(t1 varchar(20))");
    }

    @After
    public void after() {
        try {
            if (statement != null && !statement.isClosed()) {
                statement.executeUpdate("drop database if exists " + DB_NAME);
                statement.close();
            }
            if (connection != null && !connection.isClosed()) {
                connection.close();
            }
        } catch (SQLException e) {
            // ignore
        }
    }
}

