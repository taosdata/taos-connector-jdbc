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

import com.taosdata.jdbc.common.Column;
import com.taosdata.jdbc.common.ConnectionParam;
import com.taosdata.jdbc.ws.stmt2.entity.EWBackendThreadInfo;
import org.junit.Before;
import org.junit.Test;
import sun.misc.Unsafe;

import java.lang.reflect.Field;
import java.sql.SQLException;
import java.util.ArrayList;
import java.util.Collections;
import java.util.List;
import java.util.Map;
import java.util.concurrent.ArrayBlockingQueue;
import java.util.concurrent.RecursiveAction;

import static org.junit.Assert.assertEquals;
import static org.junit.Assert.assertFalse;
import static org.junit.Assert.assertTrue;
import static org.junit.Assert.fail;

/**
 * Regression tests for the progressive trigger race: a running serialization task can drain the
 * write queue and release {@code serializeRunning} between the trigger's queue checks and its CAS,
 * which used to dispatch a zero-row task that serialized and sent an empty block.
 */
public class WSEWZeroBatchDispatchTest {

    private static final Unsafe UNSAFE = unsafe();
    private static final List<RecursiveAction> DISPATCHED = new ArrayList<>();
    private static volatile int lastBatchSize = -1;

    @Before
    public void setUp() {
        DISPATCHED.clear();
        lastBatchSize = -1;
    }

    @Test
    public void progressiveTrigger_skipsDispatchWhenQueueIsDrainedBeforeCas() throws Exception {
        // isEmpty() reports non-empty on the first check, but by the time the CAS succeeds the
        // previous task has drained the queue: the sampled batch size is zero.
        ArrayBlockingQueue<Map<Integer, Column>> drainingQueue =
                new ArrayBlockingQueue<Map<Integer, Column>>(16) {
                    @Override
                    public boolean isEmpty() {
                        clear();
                        return false;
                    }
                };
        EWBackendThreadInfo info = new EWBackendThreadInfo(16, 16) {
            @Override
            public ArrayBlockingQueue<Map<Integer, Column>> getWriteQueue() {
                return drainingQueue;
            }
        };

        TriggerProbe probe = allocateWithoutConstructor(TriggerProbe.class);
        setParam(probe, batchingParam(100));

        probe.triggerSerializeProgressive(info);

        assertTrue("zero-row task must not be dispatched", DISPATCHED.isEmpty());
        assertFalse("serialize flag must be released when nothing is dispatched",
                info.getSerializeRunning().get());
    }

    @Test
    public void progressiveTrigger_dispatchesSampledBatchSizeWhenRowsRemain() throws Exception {
        EWBackendThreadInfo info = new EWBackendThreadInfo(16, 16);
        for (int i = 0; i < 3; i++) {
            info.getWriteQueue().put(Collections.<Integer, Column>emptyMap());
        }
        TriggerProbe probe = allocateWithoutConstructor(TriggerProbe.class);
        setParam(probe, batchingParam(100));

        probe.triggerSerializeProgressive(info);

        assertEquals("exactly one task expected", 1, DISPATCHED.size());
        assertEquals("batch size is sampled from the queue after the flag is held", 3, lastBatchSize);
        assertTrue("flag stays held until the dispatched task completes",
                info.getSerializeRunning().get());
        info.getSerializeRunning().set(false);
    }

    @Test
    public void legacyTaskWithZeroBatchSizeProducesNoBlock() throws Exception {
        EWBackendThreadInfo info = new EWBackendThreadInfo(16, 16);
        info.getWriteQueue().put(Collections.<Integer, Column>emptyMap());

        new WSEWPreparedStatement.LegacyWSEWSerializationTask(info, 0, null, true).invoke();

        assertTrue("zero-size task must not emit a block", info.getSerialQueue().isEmpty());
        assertFalse("task must release the serialize flag", info.getSerializeRunning().get());
        assertEquals("rows must stay queued for the next trigger", 1, info.getWriteQueue().size());
    }

    @Test
    public void legacyTaskReleasesFlagWhenComputeThrows() throws Exception {
        EWBackendThreadInfo info = new EWBackendThreadInfo(16, 16);
        info.getWriteQueue().put(Collections.<Integer, Column>emptyMap());
        info.getSerializeRunning().set(true);

        try {
            // A missing StmtInfo makes processOneRow throw an unchecked exception.
            new WSEWPreparedStatement.LegacyWSEWSerializationTask(info, 1, null, true).invoke();
            fail("expected the task to fail on the missing stmtInfo");
        } catch (RuntimeException expected) {
            // expected
        }

        assertFalse("flag must be released even when compute() throws",
                info.getSerializeRunning().get());
    }

    private static ConnectionParam batchingParam(int batchSizeByRow) throws Exception {
        ConnectionParam param = allocateWithoutConstructor(ConnectionParam.class);
        param.setBatchSizeByRow(batchSizeByRow);
        return param;
    }

    private static void setParam(WSEWColumnPreparedStatement stmt, ConnectionParam param) throws Exception {
        Field field = WSRetryableStmt.class.getDeclaredField("param");
        field.setAccessible(true);
        UNSAFE.putObject(stmt, UNSAFE.objectFieldOffset(field), param);
    }

    private static Unsafe unsafe() {
        try {
            Field field = Unsafe.class.getDeclaredField("theUnsafe");
            field.setAccessible(true);
            return (Unsafe) field.get(null);
        } catch (ReflectiveOperationException e) {
            throw new IllegalStateException("Unsafe is not accessible", e);
        }
    }

    @SuppressWarnings("unchecked")
    private static <T> T allocateWithoutConstructor(Class<T> type) throws Exception {
        return (T) UNSAFE.allocateInstance(type);
    }

    /** Never constructed normally: instances are allocated with {@link Unsafe}. */
    private static final class TriggerProbe extends WSEWColumnPreparedStatement {
        TriggerProbe() throws SQLException {
            super(null, null, null, null, null, null, null);
        }

        @Override
        protected RecursiveAction newSerializationTask(EWBackendThreadInfo backendThreadInfo,
                                                       int batchSize,
                                                       boolean progressive) {
            lastBatchSize = batchSize;
            return new RecursiveAction() {
                @Override
                protected void compute() {
                }
            };
        }

        @Override
        protected void dispatchSerializationTask(RecursiveAction task) {
            DISPATCHED.add(task);
        }
    }
}
