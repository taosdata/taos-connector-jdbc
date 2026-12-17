/*
 * Copyright (c) 2023 TAOS Data, Inc.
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

import com.taosdata.jdbc.TSDBDriver;
import com.taosdata.jdbc.common.ConnectionParam;
import com.taosdata.jdbc.utils.SpecifyAddress;
import com.taosdata.jdbc.utils.TestEnvUtil;
import com.taosdata.jdbc.utils.TestUtils;
import org.junit.AfterClass;
import org.junit.Assert;
import org.junit.BeforeClass;
import org.junit.Test;

import java.sql.*;
import java.util.HashMap;
import java.util.Map;
import java.util.Properties;

public class WSDatabaseMetaDataMainTest {

    private static Connection connection;
    private static WSDatabaseMetaData metaData;

    private static final String DB_NAME = "1" + TestUtils.camelToSnake(WSDatabaseMetaDataMainTest.class)
            + "_" + Long.toUnsignedString(System.nanoTime());

    @Test
    public void getTablesReturnsVirtualNormalAndSuperTablesButNotVirtualChildren() throws SQLException {
        Assert.assertEquals(ConnectionParam.CONNECT_MODE_BI,
                connection.unwrap(WSConnection.class).getParam().getConnectMode());
        Map<String, String> tables = getTableRemarks(null);
        Assert.assertEquals(4, tables.size());
        Assert.assertEquals("", tables.get("meta_source"));
        Assert.assertEquals("STABLE", tables.get("123dn"));
        Assert.assertEquals("", tables.get("meta_vtable_normal"));
        Assert.assertEquals("STABLE", tables.get("meta_vtable_stable"));
        Assert.assertFalse(tables.containsKey("meta_vtable_child"));
        Assert.assertFalse(tables.containsKey("123dn1"));
    }

    @Test
    public void getTablesFiltersVirtualTablesByName() throws SQLException {
        Map<String, String> tables = getTableRemarks("meta_vtable_%");
        Assert.assertEquals(2, tables.size());
        Assert.assertEquals("", tables.get("meta_vtable_normal"));
        Assert.assertEquals("STABLE", tables.get("meta_vtable_stable"));
        Assert.assertTrue(getTableRemarks("meta_vtable_child").isEmpty());
        Assert.assertTrue(getTableRemarks("meta_missing_%").isEmpty());
    }

    @Test
    public void getTablesEscapesDatabaseNames() throws SQLException {
        for (String suffix : new String[]{"_quote'2026", "_slash\\2026", "_both\\'2026", "_end\\"}) {
            String databaseName = DB_NAME + suffix;
            String databaseIdentifier = "`" + databaseName + "`";
            try (Statement statement = connection.createStatement()) {
                statement.execute("create database " + databaseIdentifier + " vgroups 1");
                try {
                    statement.execute("create table " + databaseIdentifier + ".meta_escape_source (ts timestamp, c1 int)");
                    statement.execute("create vtable " + databaseIdentifier + ".meta_escape_virtual "
                            + "(ts timestamp, c1 int from " + databaseIdentifier + ".meta_escape_source.c1)");
                    for (String catalog : new String[]{databaseName, null}) {
                        Map<String, String> tables = new HashMap<>();
                        try (ResultSet rows = metaData.getTables(catalog, "", "meta_escape_%", new String[]{"TABLE"})) {
                            while (rows.next()) {
                                if (databaseName.equals(rows.getString("TABLE_CAT"))) {
                                    tables.put(rows.getString("TABLE_NAME"), rows.getString("TABLE_TYPE"));
                                }
                            }
                        }
                        Assert.assertEquals(databaseName, 2, tables.size());
                        Assert.assertEquals("TABLE", tables.get("meta_escape_source"));
                        Assert.assertEquals("TABLE", tables.get("meta_escape_virtual"));
                    }
                } finally {
                    statement.execute("drop database " + databaseIdentifier);
                }
            }
        }
    }

    @Test
    public void getTablesEscapesTableNamePatterns() throws SQLException {
        for (String suffix : new String[]{"_quote'2026", "_slash\\2026", "_both\\'2026", "_end\\"}) {
            String tableName = "meta_escape" + suffix;
            String virtualTableName = "meta_virtual_escape" + suffix;
            try (Statement statement = connection.createStatement()) {
                statement.execute("create table `" + tableName + "` (ts timestamp, c1 int)");
                try {
                    statement.execute("create vtable `" + virtualTableName
                            + "` (ts timestamp, c1 int from meta_source.c1)");
                    try {
                        Assert.assertTrue(tableName, getTableRemarks(tableName).containsKey(tableName));
                        Assert.assertTrue(virtualTableName, getTableRemarks(virtualTableName).containsKey(virtualTableName));
                    } finally {
                        statement.execute("drop vtable `" + virtualTableName + "`");
                    }
                } finally {
                    statement.execute("drop table `" + tableName + "`");
                }
            }
        }
    }

    @Test
    public void getColumnsReturnsVirtualTableColumns() throws SQLException {
        for (String tableName : new String[]{"meta_vtable_normal", "meta_vtable_stable"}) {
            try (ResultSet columns = metaData.getColumns(DB_NAME, "", tableName, "c1")) {
                Assert.assertTrue(columns.next());
                Assert.assertEquals(tableName, columns.getString("TABLE_NAME"));
                Assert.assertEquals("c1", columns.getString("COLUMN_NAME"));
                Assert.assertEquals(Types.INTEGER, columns.getInt("DATA_TYPE"));
                Assert.assertFalse(columns.next());
            }
        }
    }

    @Test
    public void queryVirtualTablesInBiMode() throws SQLException {
        try (Statement statement = connection.createStatement()) {
            for (String tableName : new String[]{"meta_vtable_normal", "meta_vtable_stable"}) {
                try (ResultSet rows = statement.executeQuery("select c1 from " + tableName)) {
                    Assert.assertTrue(rows.next());
                    Assert.assertEquals(42, rows.getInt("c1"));
                    Assert.assertFalse(rows.next());
                }
            }
        }
    }

    private Map<String, String> getTableRemarks(String tableNamePattern) throws SQLException {
        Map<String, String> tables = new HashMap<>();
        try (ResultSet rows = metaData.getTables(DB_NAME, "", tableNamePattern, new String[]{"TABLE"})) {
            while (rows.next()) {
                Assert.assertEquals(DB_NAME, rows.getString("TABLE_CAT"));
                Assert.assertEquals("TABLE", rows.getString("TABLE_TYPE"));
                String tableName = rows.getString("TABLE_NAME");
                Assert.assertFalse("Duplicate metadata row: " + tableName, tables.containsKey(tableName));
                tables.put(tableName, rows.getString("REMARKS"));
            }
        }
        return tables;
    }

    @BeforeClass
    public static void beforeClass() throws SQLException {
        TestUtils.runInMain();
        Properties properties = new Properties();
        properties.setProperty(TSDBDriver.PROPERTY_KEY_CHARSET, "UTF-8");
        properties.setProperty(TSDBDriver.PROPERTY_KEY_LOCALE, "en_US.UTF-8");
        properties.setProperty(TSDBDriver.PROPERTY_KEY_TIME_ZONE, "UTC+8");
        properties.setProperty(TSDBDriver.PROPERTY_KEY_USER, TestEnvUtil.getUser());
        properties.setProperty(TSDBDriver.PROPERTY_KEY_PASSWORD, TestEnvUtil.getPassword());
        properties.setProperty(TSDBDriver.PROPERTY_KEY_BATCH_LOAD, "true");
        properties.setProperty(TSDBDriver.PROPERTY_KEY_CONNECT_MODE, "1");
        String url = SpecifyAddress.getInstance().getRestWithoutUrl();
        if (url == null) {
            url = "jdbc:TAOS-RS://" + TestEnvUtil.getHost() + ":" + TestEnvUtil.getWsPort() + "/";
        }

        connection = DriverManager.getConnection(url, properties);
        try (Statement statement = connection.createStatement()) {
            statement.execute("create database `" + DB_NAME + "` precision 'us' vgroups 1");
            statement.execute("use `" + DB_NAME + "`");
            statement.execute("create stable `123dn` (ts timestamp, c1 int) tags (t1 int)");
            statement.execute("insert into `123dn1` using `123dn` tags(1) values(now, 42)");
            statement.execute("create table meta_source (ts timestamp, c1 int)");
            statement.execute("insert into meta_source values(now, 42)");
            statement.execute("create vtable meta_vtable_normal (ts timestamp, c1 int from meta_source.c1)");
            statement.execute("create stable meta_vtable_stable (ts timestamp, c1 int) tags (t1 int) virtual 1");
            statement.execute("create vtable meta_vtable_child (c1 from meta_source.c1) using meta_vtable_stable tags(1)");
        }

        metaData = connection.getMetaData().unwrap(WSDatabaseMetaData.class);
    }

    @AfterClass
    public static void afterClass() throws SQLException {
        if (connection != null) {
            try (Connection cleanupConnection = connection;
                 Statement statement = cleanupConnection.createStatement()) {
                statement.executeUpdate("drop database if exists `" + DB_NAME + "`");
            }
        }
    }

}
