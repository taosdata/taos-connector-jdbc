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
import com.taosdata.jdbc.utils.SpecifyAddress;
import com.taosdata.jdbc.utils.TestEnvUtil;
import com.taosdata.jdbc.utils.TestUtils;
import org.junit.AfterClass;
import org.junit.Assert;
import org.junit.BeforeClass;
import org.junit.Test;

import java.sql.*;
import java.util.Properties;

public class WSDatabaseMetaDataTest {

        private static String url;
    private static Connection connection;
    private static WSDatabaseMetaData metaData;

    static final String HOST = TestEnvUtil.getHost();
    private static final String DB_NAME = "1" + TestUtils.camelToSnake(WSDatabaseMetaDataTest.class)
            + "_" + Long.toUnsignedString(System.nanoTime());

    @Test
    public void getTablesView() throws SQLException {
        //BI 模式下，VIEW返回空
        String[] types = new String[]{"VIEW"};
        ResultSet rs = metaData.getTables(DB_NAME, "", null, types);

        Assert.assertFalse(rs.next());
    }

    @Test
    public void getTables() throws SQLException {
        String[] types = new String[]{"TABLE"};
        ResultSet rs = metaData.getTables(DB_NAME, "", null, types);

        Assert.assertTrue(rs.next());
    }

    @Test
    public void testShowDatabase() throws SQLException {

        Statement stmt = connection.createStatement();
        ResultSet resultSet = stmt.executeQuery("show user databases");
        while (resultSet.next()) {
            System.out.println(resultSet.getString(1));
        }
    }

    @Test
    public void supportsBatchUpdates() throws SQLException {
        Assert.assertTrue(metaData.supportsBatchUpdates());
    }
    @Test
    public void testShowTables() throws SQLException {

        Statement stmt = connection.createStatement();
        ResultSet resultSet = stmt.executeQuery("show  `"+ DB_NAME +"`.tables");
        while (resultSet.next()) {
            System.out.println(resultSet.getString(1));
        }
    }

    @BeforeClass
    public static void beforeClass() throws SQLException {
        Properties properties = new Properties();
        properties.setProperty(TSDBDriver.PROPERTY_KEY_CHARSET, "UTF-8");
        properties.setProperty(TSDBDriver.PROPERTY_KEY_LOCALE, "en_US.UTF-8");
        properties.setProperty(TSDBDriver.PROPERTY_KEY_TIME_ZONE, "UTC+8");
        properties.setProperty(TSDBDriver.PROPERTY_KEY_USER, TestEnvUtil.getUser());
        properties.setProperty(TSDBDriver.PROPERTY_KEY_PASSWORD, TestEnvUtil.getPassword());
        properties.setProperty(TSDBDriver.PROPERTY_KEY_BATCH_LOAD, "true");
        properties.setProperty(TSDBDriver.PROPERTY_KEY_CONNECT_MODE, "1");
        url = SpecifyAddress.getInstance().getRestWithoutUrl();
        if (url == null) {
            url = "jdbc:TAOS-RS://" + HOST + ":" + TestEnvUtil.getWsPort() + "/";
        }

        connection = DriverManager.getConnection(url, properties);
        Statement stmt = connection.createStatement();
        stmt.execute("drop database if exists `" + DB_NAME + "`");
        stmt.execute("create database if not exists `" + DB_NAME + "` precision 'us' vgroups 1");
        stmt.execute("use `" + DB_NAME + "`");
        stmt.execute("create table `123dn` (ts TIMESTAMP,cpu_taosd FLOAT,cpu_system FLOAT,cpu_cores INT,mem_taosd FLOAT,mem_system FLOAT,mem_total INT,disk_used FLOAT,disk_total INT,band_speed FLOAT,io_read FLOAT,io_write FLOAT,req_http INT,req_select INT,req_insert INT) TAGS (dnodeid INT,fqdn BINARY(128))");
        stmt.execute("insert into `123dn1` using `123dn` tags(1,'a') (ts) values(now)");

        metaData = connection.getMetaData().unwrap(WSDatabaseMetaData.class);
    }

    @AfterClass
    public static void afterClass() throws SQLException {
        if (connection != null) {
            try (Statement statement = connection.createStatement()) {
                statement.executeUpdate("drop database if exists `" + DB_NAME + "`");
            }
            connection.close();
        }
    }

}
