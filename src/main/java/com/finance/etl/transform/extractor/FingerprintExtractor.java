package com.finance.etl.transform.extractor;

import com.finance.etl.model.RawEmail;
import java.nio.charset.StandardCharsets;
import java.security.MessageDigest;
import java.security.NoSuchAlgorithmException;
import java.util.Map;
import java.util.UUID;

/**
 * 4. 业务唯一指纹生成器 (FingerprintExtractor)
 * 职责：仅依据「发件渠道 + 真实短信正文」计算 SHA-256 哈希值，作为全局去重防重键 (msgUid)。
 * 注意：不得把 Message-ID 计入指纹 —— 同一条短信被 SmsForwarder 重发成两封邮件时 Message-ID 不同，
 * 会把同一笔消费算成两个 msgUid，导致 Iceberg Upsert 去重失效（同一笔消费记两笔）。
 */
public class FingerprintExtractor implements SmsFieldExtractor {
    private static final long serialVersionUID = 1L;

    @Override
    public Map<String, Object> extract(RawEmail email) {
        if (email == null) {
            return Map.of("msgUid", UUID.randomUUID().toString().replace("-", ""));
        }

        String sender = String.valueOf(new SenderExtractor().extract(email).getOrDefault("sender", "OTHER"));
        String content = RawBodyExtractor.resolveContent(email);
        String source = sender + "|" + content;

        String fingerprint = calculateSha256(source);
        return Map.of("msgUid", fingerprint);
    }

    private String calculateSha256(String input) {
        try {
            MessageDigest md = MessageDigest.getInstance("SHA-256");
            byte[] hash = md.digest(input.getBytes(StandardCharsets.UTF_8));
            StringBuilder hex = new StringBuilder();
            for (byte b : hash) {
                String h = Integer.toHexString(0xff & b);
                if (h.length() == 1) {
                    hex.append('0');
                }
                hex.append(h);
            }
            return hex.toString();
        } catch (NoSuchAlgorithmException e) {
            return UUID.nameUUIDFromBytes(input.getBytes(StandardCharsets.UTF_8)).toString().replace("-", "");
        }
    }
}
