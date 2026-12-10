select
	t.*
from
	core.tree t
left join core.metadata m on
	m.abs_filename = t.abs_filename
where
	m.abs_filename is null
	and
	t.size < 1000000000
    -- up to 1 GB limit
limit 1;