package com.finance.etl.transform.dedup;

import com.finance.etl.model.SmsRecord;
import com.finance.etl.util.ConfigUtils;
import org.apache.flink.api.common.functions.RichFilterFunction;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;

import java.sql.Connection;
import java.sql.DriverManager;
import java.sql.ResultSet;
import java.sql.Statement;
import java.util.HashSet;
import java.util.Set;

/**
 * ODS 写入前内容级去重算子 (MsgUidDedupFilter)
 * 职责：
 *   1. 以 `msgUid`（＝ sha256(sender + "|" + 正文) 的内容级指纹，见 FingerprintExtractor）作为唯一业务键；
 *   2. 在进入 Iceberg Sink 之前丢弃重复记录 —— 覆盖「同批内重复」与「跨批/存量重复」
 *      （存量 msg_uid 在第一次 filter 时从 raw_sms_records 懒加载一份 HashSet）；
 *   3. 从而**不再依赖 Iceberg 的 equality delete / upsert 去重**（raw 表按 month(received_at) 分区，
 *      Iceberg 规范要求 equality fields 必须包含分区源列 received_at，单靠 msg_uid 的 equality delete 会被拒）。
 *
 * 失败策略：**fail-open** —— 存量查询失败（Trino 冷连接/不可达）只打 WARN 并继续（本批仅靠批内去重），
 * 不拖死整批 ODS 作业。
 *
 * 注意：`msg_uid` 为空/blank 的记录不去重，直接放行（无法判定身份）。
 */
public class MsgUidDedupFilter extends RichFilterFunction<SmsRecord> {
    private static final long serialVersionUID = 1L;
    private static final Logger LOG = LoggerFactory.getLogger(MsgUidDedupFilter.class);

    private static final String DEFAULT_TRINO_URL = "jdbc:trino://10.0.1.113:30880/iceberg/finance";
    private static final String DEFAULT_TRINO_USER = "jason";

    /** 回看天数：只加载最近 N 天的存量 msg_uid（表总量 ~1.6k 行，30 天足够覆盖重发窗口） */
    private static final int EXISTING_LOOKBACK_DAYS = 30;

    static {
        try {
            Class.forName("io.trino.jdbc.TrinoDriver");
        } catch (ClassNotFoundException e) {
            LOG.warn("Trino JDBC Driver not found on classpath: {}", e.getMessage());
        }
    }

    private final Set<String> seenMsgUids;
    private final boolean loadExistingFromLakehouse;

    private transient boolean existingLoaded = false;
    private transient long passedCount = 0L;
    private transient long droppedCount = 0L;

    public MsgUidDedupFilter() {
        this(new HashSet<>(), true);
    }

    /** 单测/嵌入式用法：注入已有 msg_uid 集合，可不连 Trino */
    public MsgUidDedupFilter(Set<String> seedMsgUids, boolean loadExistingFromLakehouse) {
        this.seenMsgUids = seedMsgUids != null ? new HashSet<>(seedMsgUids) : new HashSet<>();
        this.loadExistingFromLakehouse = loadExistingFromLakehouse;
    }

    @Override
    public boolean filter(SmsRecord record) {
        if (record == null) {
            return false;
        }

        String msgUid = record.getMsgUid();
        if (msgUid == null || msgUid.trim().isEmpty()) {
            passedCount++;
            return true; // 无指纹的行不属于可判定重复，直接放行
        }

        ensureExistingLoaded();

        boolean isNew = seenMsgUids.add(msgUid.trim());
        if (isNew) {
            passedCount++;
        } else {
            droppedCount++;
            LOG.info("🚫 [MsgUid Dedup] Dropped duplicate SMS record: id={}, msgUid={}...",
                    record.getId(), msgUid.length() > 12 ? msgUid.substring(0, 12) : msgUid);
        }
        return isNew;
    }

    /**
     * 懒加载存量 msg_uid（第一次遇到带指纹的记录时触发一次）；fail-open。
     */
    private void ensureExistingLoaded() {
        if (existingLoaded) {
            return;
        }
        existingLoaded = true;
        if (!loadExistingFromLakehouse) {
            return;
        }

        String url = ConfigUtils.get("TRINO_JDBC_URL", DEFAULT_TRINO_URL);
        String user = ConfigUtils.get("TRINO_USER", DEFAULT_TRINO_USER);
        String password = ConfigUtils.get("TRINO_PASSWORD", null);

        long start = System.currentTimeMillis();
        try (Connection conn = DriverManager.getConnection(url, user, password);
             Statement stmt = conn.createStatement();
             ResultSet rs = stmt.executeQuery(
                     "SELECT DISTINCT msg_uid FROM raw_sms_records "
                             + "WHERE received_at >= now() - INTERVAL '" + EXISTING_LOOKBACK_DAYS + "' DAY")) {
            while (rs.next()) {
                String uid = rs.getString(1);
                if (uid != null && !uid.trim().isEmpty()) {
                    seenMsgUids.add(uid.trim());
                }
            }
            LOG.info("📥 [MsgUid Dedup] Loaded {} existing msg_uid(s) from lakehouse in {} ms",
                    seenMsgUids.size(), System.currentTimeMillis() - start);
        } catch (Exception e) {
            // fail-open：宁可本批漏一次去重，也不拖死整个 ODS 批作业
            LOG.warn("⚠️ [MsgUid Dedup] Failed to load existing msg_uid from Trino ({}); "
                            + "proceeding with in-batch dedup only (fail-open): {}",
                    url, e.getMessage());
        }
    }

    @Override
    public void close() throws Exception {
        LOG.info("🧮 [MsgUid Dedup] Filter summary: passed={}, dropped={}, seenTotal={}",
                passedCount, droppedCount, seenMsgUids.size());
        super.close();
    }
}
