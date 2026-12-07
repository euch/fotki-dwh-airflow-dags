select
	t.*
from
	core.tree t
join core.metadata m on
	m.abs_filename = t.abs_filename
left join core.caption c on
	c.hash = m.hash
where
	m.preview is not null
	and
	(
		c.hash is null
		or
		c.caption_conf_id <> (select id from core.current_caption_conf limit 1)
	)
limit 1;
