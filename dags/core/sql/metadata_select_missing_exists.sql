select
	t.*
from
	core.tree t
left join core.metadata m on
	m.abs_filename = t.abs_filename
where
	m.abs_filename is null
limit 1;