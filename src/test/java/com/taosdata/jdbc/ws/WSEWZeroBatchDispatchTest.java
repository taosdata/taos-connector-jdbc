package com.taosdata.jdbc.ws;

import com.taosdata.jdbc.AbstractConnection;
import com.taosdata.jdbc.common.Column;
import com.taosdata.jdbc.common.ConnectionParam;
import com.taosdata.jdbc.enums.WSFunction;
import com.taosdata.jdbc.utils.SyncObj;
import com.taosdata.jdbc.ws.stmt2.entity.EWBackendThreadInfo;
import com.taosdata.jdbc.ws.stmt2.entity.EWRawBlock;
import com.taosdata.jdbc.ws.stmt2.entity.PstmtConInfo;
import com.taosdata.jdbc.ws.stmt2.entity.StmtInfo;
import io.netty.buffer.ByteBuf;
import io.netty.buffer.Unpooled;
import org.junit.Test;

import java.lang.reflect.Method;
import java.util.Collections;
import java.util.Map;
import java.util.concurrent.ArrayBlockingQueue;
import java.util.concurrent.atomic.AtomicBoolean;
import java.util.concurrent.atomic.AtomicInteger;

import static org.junit.Assert.assertEquals;
import static org.junit.Assert.assertFalse;
import static org.junit.Assert.assertNull;
import static org.junit.Assert.assertThrows;
import static org.junit.Assert.assertTrue;
import static org.junit.Assert.fail;
import static org.mockito.Mockito.doReturn;
import static org.mockito.Mockito.mock;
import static org.mockito.Mockito.spy;
import static org.mockito.Mockito.verify;

public class WSEWZeroBatchDispatchTest {
    @Test
    public void progressiveTriggerSkipsQueueDrainedBeforeCas() throws Exception {
        EWBackendThreadInfo backend = spy(new EWBackendThreadInfo(2, 2));
        ArrayBlockingQueue<Map<Integer, Column>> writeQueue = new ArrayBlockingQueue<Map<Integer, Column>>(2) {
            @Override
            public boolean isEmpty() {
                clear();
                backend.getSerializeRunning().set(false);
                return false;
            }
        };
        writeQueue.add(Collections.emptyMap());
        doReturn(writeQueue).when(backend).getWriteQueue();
        doReturn(new ArrayBlockingQueue<EWRawBlock>(2) {
            @Override
            public void put(EWRawBlock block) {
                if (block.getByteBuf() != null) {
                    block.getByteBuf().release();
                }
            }
        }).when(backend).getSerialQueue();
        backend.getSerializeRunning().set(true);

        Method trigger = WSEWPreparedStatement.class.getDeclaredMethod(
                "triggerSerializeProgressive", EWBackendThreadInfo.class, StmtInfo.class, int.class);
        trigger.setAccessible(true);
        trigger.invoke(null, backend, new StmtInfo("insert into ? values (?)"), 2);

        verify(backend).getSerialQueue();
        assertFalse(backend.getSerializeRunning().get());
    }

    @Test
    public void serializationWithNoRowsLeavesPendingRowsUntouched() {
        EWBackendThreadInfo backend = new EWBackendThreadInfo(2, 2);
        backend.getWriteQueue().add(Collections.emptyMap());
        backend.getSerializeRunning().set(true);

        new WSEWPreparedStatement.WSEWSerializationTask(
                backend, 0, new StmtInfo("insert into ? values (?)"), true).invoke();

        EWRawBlock block = backend.getSerialQueue().poll();
        try {
            assertNull("zero rows must not produce a block", block);
            assertEquals(1, backend.getWriteQueue().size());
            assertFalse(backend.getSerializeRunning().get());
        } finally {
            if (block != null && block.getByteBuf() != null) {
                block.getByteBuf().release();
            }
        }
    }

    @Test
    public void serializationReleasesFlagIfRowProcessingThrows() {
        EWBackendThreadInfo backend = new EWBackendThreadInfo(2, 2);
        backend.getWriteQueue().add(Collections.emptyMap());
        backend.getSerializeRunning().set(true);
        IllegalStateException failure = new IllegalStateException("test row processing failure");
        WSEWPreparedStatement.WSEWSerializationTask task = new WSEWPreparedStatement.WSEWSerializationTask(
                backend, 1, new StmtInfo("insert into ? values (?)"), true) {
            @Override
            public void processOneRow(Map<Integer, Column> row) {
                throw failure;
            }
        };

        assertThrows(IllegalStateException.class, task::invoke);
        assertTrue(backend.getSerialQueue().isEmpty());
        assertFalse(backend.getSerializeRunning().get());
    }

    @Test
    public void workerReleasesZeroRowBufferWithoutSending() throws Exception {
        EWBackendThreadInfo backend = new EWBackendThreadInfo(2, 2);
        ConnectionParam param = new ConnectionParam.Builder(Collections.emptyList()).setBatchSizeByRow(2).build();
        Transport transport = new Transport(WSFunction.WS, param, new InFlightRequest(2)) {
            @Override
            public boolean isConnected() {
                return false;
            }
        };
        PstmtConInfo connection = new PstmtConInfo(transport, param, null, mock(AbstractConnection.class), 1L);
        WSEWPreparedStatement.WorkerThread worker = new WSEWPreparedStatement.WorkerThread(
                backend, new StmtInfo("insert into ? values (?)"), connection,
                new AtomicBoolean(true), new AtomicInteger(), new AtomicInteger(), new AtomicInteger(), new SyncObj()) {
            @Override
            public void writeBlockWithRetry(ByteBuf block) {
                fail("zero-row block must not be sent");
            }
        };
        ByteBuf buffer = Unpooled.buffer(1);
        backend.getSerialQueue().add(new EWRawBlock(buffer, 0, null));
        try {
            worker.run();
            assertEquals(0, buffer.refCnt());
            assertNull(worker.getAndClearLastError());
        } finally {
            if (buffer.refCnt() > 0) {
                buffer.release();
            }
        }
    }
}
