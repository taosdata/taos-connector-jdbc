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

package com.taosdata.jdbc;

import com.taosdata.jdbc.utils.SpecifyAddress;
import com.taosdata.jdbc.utils.TestEnvUtil;
import com.taosdata.jdbc.utils.VersionUtil;
import org.junit.Assert;
import org.junit.Test;

import java.io.IOException;
import java.sql.Connection;
import java.sql.DatabaseMetaData;
import java.sql.DriverManager;
import java.sql.ResultSet;
import java.sql.SQLException;
import java.sql.Statement;
import java.util.Properties;

import static org.mockito.ArgumentMatchers.anyString;
import static org.mockito.Mockito.*;

public class AbstractDatabaseMetaDataVesionTest {
    Connection connection;
    static final String host = TestEnvUtil.getHost();

    @Test
    public void getTablesChecksVirtualTableVersionBoundary() throws SQLException {
        for (String version : new String[]{"3.4.2.0", "3.4.2.0.enterprise", "3.4.2.0.community",
                "3.4.2.1.alpha.enterprise", "3.4.3.3.enterprise", "4.0.0.0"}) {
            AbstractConnection connection = mock(AbstractConnection.class,
                    withSettings().useConstructor(new Properties(), version).defaultAnswer(CALLS_REAL_METHODS));
            Assert.assertTrue(version, connection.isSupportVirtualTables());
            verify(connection, never()).getMetaData();
        }
        for (String version : new String[]{null, "", TSDBConstants.UNKNOWN_VERSION,
                "3.3.6.0", "3.4.1.99", "3.4.2.0.alpha.community"}) {
            Assert.assertFalse(version, VersionUtil.supportVirtualTables(version));
        }
    }

    @Test
    public void getTablesCachesVersionForConnectionsWithoutHandshakeVersion() throws SQLException {
        for (String version : new String[]{"3.3.6.0", "3.4.2.0"}) {
            AbstractConnection connection = mock(AbstractConnection.class,
                    withSettings().useConstructor(new Properties(), TSDBConstants.UNKNOWN_VERSION)
                            .defaultAnswer(CALLS_REAL_METHODS));
            DatabaseMetaData metadata = mock(DatabaseMetaData.class);
            when(connection.getMetaData()).thenReturn(metadata);
            when(metadata.getDatabaseProductVersion()).thenReturn(version);
            Assert.assertEquals(version, "3.4.2.0".equals(version), connection.isSupportVirtualTables());
            Assert.assertEquals(version, "3.4.2.0".equals(version), connection.isSupportVirtualTables());
            verify(metadata, times(1)).getDatabaseProductVersion();
        }
    }

    @Test
    public void getTablesSkipsVirtualQueryOnOlderServers() throws SQLException {
        for (String version : new String[]{"3.3.6.0", "3.4.1.99.enterprise", "3.4.2.0.alpha"}) {
            AbstractConnection connection = mock(AbstractConnection.class,
                    withSettings().useConstructor(new Properties(), version).defaultAnswer(CALLS_REAL_METHODS));
            Statement statement = mock(Statement.class);
            when(connection.createStatement()).thenReturn(statement);
            when(statement.executeQuery(anyString())).thenAnswer(invocation -> {
                String sql = invocation.getArgument(0);
                if (sql.contains("information_schema.ins_tables")) {
                    throw new SQLException("Virtual table query is unsupported on " + version);
                }
                ResultSet rows = mock(ResultSet.class);
                if (sql.contains("ins_databases") || sql.endsWith(" databases")) {
                    when(rows.next()).thenReturn(true, false);
                    when(rows.getString("name")).thenReturn("metadata_version_test");
                } else if (sql.startsWith("show `metadata_version_test`.tables")) {
                    when(rows.next()).thenReturn(true, false);
                    when(rows.getString("table_name")).thenReturn("ordinary_table");
                }
                return rows;
            });
            TSDBDatabaseMetaData metadata = new TSDBDatabaseMetaData("", "root");
            metadata.setConnection(connection);
            for (String catalog : new String[]{"metadata_version_test", null}) {
                try (ResultSet rows = metadata.getTables(catalog, "", null, new String[]{"TABLE"})) {
                    Assert.assertTrue(version, rows.next());
                    Assert.assertEquals("ordinary_table", rows.getString("TABLE_NAME"));
                    Assert.assertFalse(rows.next());
                }
            }
        }
    }

    @Test
    public void testJni() throws IOException, SQLException {
        String url = SpecifyAddress.getInstance().getJniUrl();
        if (url == null) {
            url = "jdbc:TAOS://" + host + ":" + TestEnvUtil.getJniPort() + "/?user=" + TestEnvUtil.getUser() + "&password=" + TestEnvUtil.getPassword();
        }
        connection = DriverManager.getConnection(url);
        DatabaseMetaData metaData = connection.getMetaData();
        Properties properties = new Properties();
        properties.load(AbstractDatabaseMetaDataVesionTest.class.getClassLoader().getResourceAsStream("taos-jdbc-version.properties"));
        String productName = properties.getProperty("PRODUCT_NAME");
        String driverVersion = properties.getProperty("DRIVER_VERSION");
        Assert.assertNotNull(metaData.getDatabaseProductVersion());
        Assert.assertEquals(productName, metaData.getDatabaseProductName());
        Assert.assertEquals(driverVersion, metaData.getDriverVersion());
        Assert.assertNotEquals(0, metaData.getDriverMajorVersion());
        Assert.assertNotEquals(0, metaData.getDriverMinorVersion());
        connection.close();
    }

    @Test
    public void testRest() throws IOException, SQLException {
        String url = SpecifyAddress.getInstance().getJniUrl();
        if (url == null) {
            url = "jdbc:TAOS-RS://" + host + ":" + TestEnvUtil.getRsPort() + "/?user=" + TestEnvUtil.getUser() + "&password=" + TestEnvUtil.getPassword();
        }
        connection = DriverManager.getConnection(url);
        DatabaseMetaData metaData = connection.getMetaData();
        Properties properties = new Properties();
        properties.load(AbstractDatabaseMetaDataVesionTest.class.getClassLoader().getResourceAsStream("taos-jdbc-version.properties"));
        String productName = properties.getProperty("PRODUCT_NAME");
        String driverVersion = properties.getProperty("DRIVER_VERSION");
        Assert.assertNotNull(metaData.getDatabaseProductVersion());
        Assert.assertEquals(productName, metaData.getDatabaseProductName());
        Assert.assertEquals(driverVersion, metaData.getDriverVersion());
        Assert.assertNotEquals(0, metaData.getDriverMajorVersion());
        Assert.assertNotEquals(0, metaData.getDriverMinorVersion());
        connection.close();
    }

    @Test
    public void testWebsocket() throws IOException, SQLException {
        String url = SpecifyAddress.getInstance().getRestUrl();
        if (url == null) {
            url = "jdbc:TAOS-RS://" + host + ":" + TestEnvUtil.getRsPort() + "/?user=" + TestEnvUtil.getUser() + "&password=" + TestEnvUtil.getPassword();
        }
        Properties config = new Properties();
        config.setProperty(TSDBDriver.PROPERTY_KEY_BATCH_LOAD, "true");
        connection = DriverManager.getConnection(url, config);
        DatabaseMetaData metaData = connection.getMetaData();
        Properties properties = new Properties();
        properties.load(AbstractDatabaseMetaDataVesionTest.class.getClassLoader().getResourceAsStream("taos-jdbc-version.properties"));
        String productName = properties.getProperty("PRODUCT_NAME");
        String driverVersion = properties.getProperty("DRIVER_VERSION");
        Assert.assertNotNull(metaData.getDatabaseProductVersion());
        Assert.assertEquals(productName, metaData.getDatabaseProductName());
        Assert.assertEquals(driverVersion, metaData.getDriverVersion());
        Assert.assertNotEquals(0, metaData.getDriverMajorVersion());
        Assert.assertNotEquals(0, metaData.getDriverMinorVersion());
        connection.close();
    }

}
