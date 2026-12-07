WITH upd AS (
    UPDATE log.core_log
       SET caption_add_ts = now()
     WHERE abs_filename = %s
    RETURNING 1
)
INSERT INTO core.caption (hash, caption_conf_id, caption)
VALUES (%s, %s, %s);
