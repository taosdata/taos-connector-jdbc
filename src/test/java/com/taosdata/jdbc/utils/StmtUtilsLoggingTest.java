package com.taosdata.jdbc.utils;

import com.taosdata.jdbc.ws.Transport;
import com.taosdata.jdbc.ws.entity.Request;
import org.junit.Test;
import org.mockito.ArgumentCaptor;

import java.io.ByteArrayOutputStream;
import java.io.PrintStream;
import java.sql.SQLException;
import java.util.List;
import java.util.Locale;

import static org.junit.Assert.assertEquals;
import static org.junit.Assert.assertFalse;
import static org.junit.Assert.assertSame;
import static org.junit.Assert.assertThrows;
import static org.junit.Assert.assertTrue;
import static org.mockito.ArgumentMatchers.any;
import static org.mockito.Mockito.mock;
import static org.mockito.Mockito.times;
import static org.mockito.Mockito.verify;
import static org.mockito.Mockito.when;

public class StmtUtilsLoggingTest {
    @Test
    public void logsReconnectWithTheFailedAttemptQid() throws Exception {
        Transport transport = mock(Transport.class);
        SQLException firstFailure = new SQLException("first failure", "HY000", 0x12);
        SQLException lastFailure = new SQLException("last failure", "HY000", Integer.MIN_VALUE);
        when(transport.send(any(Request.class))).thenThrow(firstFailure, lastFailure);
        when(transport.getReconnectCount()).thenReturn(0, 1, 1, 1);

        ByteArrayOutputStream output = new ByteArrayOutputStream();
        PrintStream originalError = System.err;
        try (PrintStream capturedError = new PrintStream(output, true, "UTF-8")) {
            System.setErr(capturedError);
            assertSame(lastFailure, assertThrows(SQLException.class,
                    () -> StmtUtils.initStmtWithRetry(transport, "select 1", 2)));
        } finally {
            System.setErr(originalError);
        }

        ArgumentCaptor<Request> requests = ArgumentCaptor.forClass(Request.class);
        verify(transport, times(2)).send(requests.capture());
        List<Request> attempts = requests.getAllValues();
        String firstQid = String.format(Locale.ROOT, "QID:0x%016x", attempts.get(0).id());
        String lastQid = String.format(Locale.ROOT, "QID:0x%016x", attempts.get(1).id());
        String log = output.toString("UTF-8");
        String reconnectMessage = " connection reestablished, need to init stmt obj";

        int firstError = log.indexOf(firstQid
                + " stmt.id:0, retry:0, code:0x00000012, init stmt failed: first failure");
        int reconnect = log.indexOf(firstQid + reconnectMessage);
        int lastError = log.indexOf(lastQid
                + " stmt.id:0, retry:1, code:0x80000000, init stmt failed: last failure");
        assertTrue(log, firstError >= 0 && reconnect > firstError && lastError > reconnect);
        assertFalse(log, log.contains(lastQid + reconnectMessage));
    }

    @Test
    public void formatsQidAndErrorCodeAtBoundaries() {
        assertEquals("QID:0x0000000000000000", ReqId.formatQid(0));
        assertEquals("QID:0x8000000000000000", ReqId.formatQid(Long.MIN_VALUE));
        assertEquals("0x00000000", ReqId.formatCode(0));
        assertEquals("0xffffffff", ReqId.formatCode(-1));
    }
}
