# SQL: parsing, planning and execution

## Parser

`sql.Lex` produces tokens, folding keywords to upper case and unquoted
identifiers to lower case. `"Quoted"` identifiers keep their case. Comments
are `--` and `/* */`. The recursive-descent parser follows this precedence:

```
OR < AND < NOT < comparison / IS NULL / IN / BETWEEN / LIKE < + - || < * / % < unary - < primary
```

Nesting depth is capped at 200 so that hostile input cannot overflow the
stack. Every AST node has a canonical `String()`. `FuzzParser` checks that
any accepted statement prints to SQL that parses back to the same text.

## Planner (`exec.Planner`)

1. Resolve FROM tables and aliases. Collect WHERE and ON conjuncts, and work
   out which tables each conjunct references. Ambiguous or unknown columns
   are rejected here.
2. **Access paths:** conjuncts that touch only one table are pushed into that
   table's scan. For each index, conjuncts of the form `col op constant` or
   `col BETWEEN c1 AND c2` are folded into the tightest `[lo, hi]` byte range
   over encoded keys, with constants coerced to the column type. An equality
   range wins over a plain range, and any range wins over a sequential scan.
   Conjuncts fully captured by the chosen range are dropped from the residual
   filter.
3. **Joins** are left-deep in FROM order. For each inner table, the planner
   chooses:
   - `IndexNestedLoopJoin` if an equi-join condition compares an indexed
     inner column with an expression over already-joined tables;
   - otherwise `HashJoin` if any equi-join condition exists. It builds on the
     inner side, and numeric keys are normalized so `1 = 1.0` matches;
   - otherwise `NestedLoopJoin` over the materialized inner side.
4. **Aggregation:** if there is a GROUP BY or any aggregate call, a
   `HashAggregate` outputs the group keys followed by the aggregates.
   Expressions above it (select list, HAVING, ORDER BY) are compiled in a
   scope that maps group expressions and aggregate calls, by their canonical
   text, to output slots. A bare column outside GROUP BY is an error, as in
   PostgreSQL.
5. **Output:** project the select list. ORDER BY resolves output positions,
   aliases, select-list expressions and, failing those, arbitrary
   expressions, which become hidden projected columns that a final
   projection trims. The pipeline is then `Distinct`, `Sort`, `Limit`.

There are no statistics, so these are fixed rules, not cost-based choices.

## Executor

Operators implement `Open / Next / Close` and pull one row at a time:
`SeqScan`, `IndexScan`, `Values`, `Filter`, `Project`, `NestedLoopJoin`,
`HashJoin`, `IndexNestedLoopJoin`, `HashAggregate`, `Sort`, `Distinct`,
`Limit`. Scans copy one page of tuples at a time and hold no pins between
calls. `Sort`, the hash-join build side and aggregation materialize in
memory, with no spilling to disk.

Expressions compile once into closures. Comparisons, AND/OR/NOT, IN and LIKE
follow SQL three-valued logic, and WHERE keeps only rows whose predicate is
TRUE.

Integer `+ - * /`, unary minus, `ABS` and `SUM` are overflow-checked and
fail with SQLSTATE 22003 ("integer out of range") instead of wrapping.
`-9223372036854775808` parses as an INTEGER literal. Comparisons between
types that are statically incompatible (a FLOAT column against a TEXT
column, say) are rejected while planning, with SQLSTATE 42804. Without
that, a hash join on such keys could silently match nothing where `<`
would raise an error. Hash-join keys also carry a type-class prefix, so
values of different types can never collide.

Errors carry SQLSTATE codes as typed values (`dberr.Error`), and the wire
server classifies them with `errors.As`, not message text.

Operators expose a static type per output column when known. For a SELECT,
the engine can stream rows to a `RowSink` as `Next` produces them
(`Session.ExecStream`, which the wire server uses), so a large result is not
collected in memory. Sort, hash-join build sides and hash aggregation still
materialize internally.

`EXPLAIN` prints the operator tree:

```
brickdb=> explain select e.name, e.salary from emp e join dept d on e.dept_id = d.id
          where d.name = 'eng' order by e.salary desc limit 10;
 Limit 10
 -> Sort e.salary DESC
   -> Project e.name, e.salary
     -> IndexNestedLoopJoin dept AS d USING dept_pkey on e.dept_id = d.id filter=(d.name = 'eng')
       -> SeqScan emp AS e
```

## DML

`UPDATE` and `DELETE` first plan an access path (so they use indexes), then
**materialize the matching RIDs and rows before modifying anything**. This
avoids the Halloween problem, where updated rows would be seen again by the
same scan. Every index entry is maintained:

- `UPDATE` re-keys only the indexes whose column changed, unless the row
  moved to another page, in which case every index is re-keyed;
- unique checks seek the encoded value prefix in the B+tree;
- NULLs never conflict with each other.

Each statement runs under a savepoint, so a failure (for example a unique
violation on the 3rd of 5 rows) rolls back only that statement.
