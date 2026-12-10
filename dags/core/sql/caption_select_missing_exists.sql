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
	c.hash is null
limit 1;
