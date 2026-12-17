package com.finance.etl.transform.dedup;

import com.finance.etl.model.SmsRecord;
import org.junit.jupiter.api.DisplayName;
import org.junit.jupiter.api.Test;

import java.util.HashSet;
import java.util.Set;

import static org.junit.jupiter.api.Assertions.assertFalse;
import static org.junit.jupiter.api.Assertions.assertTrue;

/**
 * MsgUidDedupFilter（ODS 写前内容级去重）单元测试
 */
@DisplayName("MsgUidDedupFilter: 同批重复 + 存量重复都必须丢弃")
class MsgUidDedupFilterTest {

    private static SmsRecord record(long id, String msgUid) {
        SmsRecord r = new SmsRecord();
        r.setId(id);
        r.setMsgUid(msgUid);
        return r;
    }

    @Test
    @DisplayName("存量已存在的 msgUid 丢弃；新的放行；同批第二次出现丢弃")
    void testDedupExistingAndInBatch() {
        Set<String> existing = new HashSet<>();
        existing.add("uid-already-in-lakehouse");
        MsgUidDedupFilter filter = new MsgUidDedupFilter(existing, false);

        assertFalse(filter.filter(record(1001L, "uid-already-in-lakehouse")),
                "存量 raw_sms_records 里已有的 msgUid 必须丢弃（跨批重发）");
        assertTrue(filter.filter(record(1002L, "uid-new-1")),
                "首次出现的新 msgUid 必须放行");
        assertFalse(filter.filter(record(1003L, "uid-new-1")),
                "同批内第二次出现同一 msgUid 必须丢弃（同批重发/重发两封邮件）");
        assertTrue(filter.filter(record(1004L, "uid-new-2")),
                "另一个新 msgUid 必须放行");
    }

    @Test
    @DisplayName("msgUid 为空的行不去重、直接放行")
    void testBlankMsgUidPassThrough() {
        MsgUidDedupFilter filter = new MsgUidDedupFilter(new HashSet<>(), false);

        assertTrue(filter.filter(record(2001L, null)), "msgUid=null 应放行");
        assertTrue(filter.filter(record(2002L, "")), "msgUid=空串 应放行");
        assertTrue(filter.filter(record(2003L, "   ")), "msgUid=空白 应放行");
    }

    @Test
    @DisplayName("null 记录直接被丢弃")
    void testNullRecordDropped() {
        MsgUidDedupFilter filter = new MsgUidDedupFilter(new HashSet<>(), false);
        assertFalse(filter.filter(null));
    }
}
