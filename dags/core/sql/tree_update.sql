with
old_files as materialized (
  select c.abs_filename
  from core.tree c
  where not exists (
    select 1 from raw.tree_all r where r.abs_filename = c.abs_filename
  )
),
new_files as materialized (
  select r.*
  from raw.tree_all r
  where not exists (
    select 1 from core.tree c where c.abs_filename = r.abs_filename
  )
),
archived as (
  insert into log.core_deleted_log
    (abs_filename, hash, tree_del_ts, tree_add_ts, metadata_add_ts, caption_add_ts)
  select l.abs_filename, l.hash, now(),
         l.tree_add_ts, l.metadata_add_ts, l.caption_add_ts
  from log.core_log l
  where l.abs_filename in (select abs_filename from old_files)
),
deleted_log as (
  delete from log.core_log l
  where l.abs_filename in (select abs_filename from old_files)
),
deleted_tree as (
  delete from core.tree c
  where c.abs_filename in (select abs_filename from old_files)
),
inserted_tree as (
  insert into core.tree
    (abs_filename, last_modified_ts, "size", "type", base_path, relative_path)
  select abs_filename, last_modified_ts, "size", "type", base_path, relative_path
  from new_files
  returning abs_filename
)
insert into log.core_log (abs_filename, tree_add_ts)
select abs_filename, now() from inserted_tree;