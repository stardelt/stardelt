//! Statement classification for the Agent's plan steps (stardelt/stardelt#3730).
//!
//! Every statement a person may run in the SQL editor may be a plan step; Nova only
//! classifies it for the approval card and the production guard. A `read` statement runs
//! through `sql_read`, never as a plan step; `change` is a normal approval, `destructive`
//! a red step (and administrator-only on a production catalog); `never` is refused with
//! the sentence the model hears.

/// How a statement is approved. [`Class::as_str`] is the stored/audit word.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub(crate) enum Class {
    Read,
    Change,
    Destructive,
    Never,
}

impl Class {
    pub(crate) fn as_str(self) -> &'static str {
        match self {
            Class::Read => "read",
            Class::Change => "change",
            Class::Destructive => "destructive",
            Class::Never => "never",
        }
    }
}

/// The statement kind as its short upper-case name.
pub(crate) type Kind = &'static str;

/// The first object a statement addresses: lower-cased, unquoted parts. A three-part name
/// fills all three, a two-part table fills `schema` and `object` (schema statements fill
/// `catalog` and `object`), and a one-part name fills `object` only.
#[derive(Clone, Debug, Default, PartialEq, Eq)]
pub(crate) struct Target {
    pub catalog: Option<String>,
    pub schema: Option<String>,
    pub object: Option<String>,
}

impl Target {
    /// The target as written without quotes or a catalog-less qualifier, for the refuse
    /// sentence: `orders`, `shop.orders`, `bronze.shop.orders`.
    pub(crate) fn written(&self) -> Option<String> {
        let parts: Vec<&str> = [
            self.catalog.as_deref(),
            self.schema.as_deref(),
            self.object.as_deref(),
        ]
        .into_iter()
        .flatten()
        .collect();
        if parts.is_empty() {
            None
        } else {
            Some(parts.join("."))
        }
    }
}

/// A refusal: `never` (or an empty / two-statement proposal) and the sentence to say.
#[derive(Clone, Debug, PartialEq, Eq)]
pub(crate) struct Refusal {
    pub class: Class,
    pub sentence: String,
}

/// Statements whose procedure last name is maintenance (`ALTER TABLE … EXECUTE` and
/// `CALL`).
const MAINTENANCE: [&str; 3] = ["optimize", "expire_snapshots", "remove_orphan_files"];

const ACCESS_SENTENCE: &str = "access is managed on the Catalog resource, not with SQL";
const UNPARSED_SENTENCE: &str = "this statement cannot be proposed";

/// Classify one SQL statement: its class, kind and target object, or the refusal.
pub(crate) fn statement_class(sql: &str) -> Result<(Class, Kind, Option<Target>), Refusal> {
    if sql.trim().is_empty() {
        return Err(refusal("the statement is empty"));
    }
    let (text, another) = crate::mcp::strip_comments(sql);
    if another {
        return Err(refusal("one statement only"));
    }
    let statement = text.trim().trim_end_matches(';').trim();
    if statement.is_empty() {
        return Err(refusal("the statement is empty"));
    }
    let words: Vec<String> = statement
        .split_whitespace()
        .map(|word| word.to_lowercase())
        .collect();
    let Some(first_raw) = words.first() else {
        return Err(refusal("the statement is empty"));
    };
    let first = first_raw.trim_start_matches('(');
    let word = |at: usize| words.get(at).map(String::as_str);

    match first {
        "select" | "with" | "show" | "describe" | "explain" | "values" | "table" => {
            let kind = match first {
                "select" => "SELECT",
                "with" => "WITH",
                "show" => "SHOW",
                "describe" => "DESCRIBE",
                "explain" => "EXPLAIN",
                "values" => "VALUES",
                "table" => "TABLE",
                _ => unreachable!(),
            };
            Ok((Class::Read, kind, None))
        }
        "insert" => {
            let target = (word(1) == Some("into"))
                .then(|| target_after(&words, 2, false))
                .flatten();
            Ok((Class::Change, "INSERT", target))
        }
        "update" => {
            let target = target_after(&words, 1, false);
            Ok((Class::Change, "UPDATE", target))
        }
        "delete" => {
            let target = (word(1) == Some("from"))
                .then(|| target_after(&words, 2, false))
                .flatten();
            let class = if has_top_level_word(statement, "where") {
                Class::Change
            } else {
                Class::Destructive
            };
            Ok((class, "DELETE", target))
        }
        "merge" => {
            let target = (word(1) == Some("into"))
                .then(|| target_after(&words, 2, false))
                .flatten();
            Ok((Class::Change, "MERGE", target))
        }
        "truncate" => {
            let target = (word(1) == Some("table"))
                .then(|| target_after(&words, 2, false))
                .flatten();
            Ok((Class::Destructive, "TRUNCATE", target))
        }
        "refresh" => {
            if word(1) == Some("materialized") && word(2) == Some("view") {
                Ok((
                    Class::Change,
                    "REFRESH MATERIALIZED VIEW",
                    target_after(&words, 3, false),
                ))
            } else {
                Err(refusal(UNPARSED_SENTENCE))
            }
        }
        "comment" => {
            if word(1) != Some("on") {
                return Err(refusal(UNPARSED_SENTENCE));
            }
            let target = match word(2) {
                Some("table") | Some("column") => target_after(&words, 3, false),
                _ => None,
            };
            Ok((Class::Change, "COMMENT", target))
        }
        "call" => {
            if words
                .get(1)
                .and_then(|token| procedure_name(token))
                .is_some_and(|name| MAINTENANCE.contains(&name.as_str()))
            {
                Ok((Class::Change, "CALL", None))
            } else {
                Err(refusal(UNPARSED_SENTENCE))
            }
        }
        "grant" => Err(Refusal {
            class: Class::Never,
            sentence: ACCESS_SENTENCE.to_string(),
        }),
        "revoke" => Err(Refusal {
            class: Class::Never,
            sentence: ACCESS_SENTENCE.to_string(),
        }),
        "set" => {
            if word(1) == Some("role")
                || (word(1) == Some("session") && word(2) == Some("authorization"))
            {
                Err(Refusal {
                    class: Class::Never,
                    sentence: ACCESS_SENTENCE.to_string(),
                })
            } else {
                Err(refusal(UNPARSED_SENTENCE))
            }
        }
        "drop" => {
            if word(1) == Some("role") {
                return Err(Refusal {
                    class: Class::Never,
                    sentence: ACCESS_SENTENCE.to_string(),
                });
            }
            let (schema_object, at) = match (word(1), word(2)) {
                (Some("table") | Some("view"), _) => (false, Some(2)),
                (Some("schema"), _) => (true, Some(2)),
                (Some("materialized"), Some("view")) => (false, Some(3)),
                _ => (false, None),
            };
            let target = at.and_then(|at| target_after(&words, at, schema_object));
            Ok((Class::Destructive, "DROP", target))
        }
        "create" => classify_create(&words),
        "alter" => classify_alter(&words),
        _ => Err(refusal(UNPARSED_SENTENCE)),
    }
}

fn refusal(sentence: &str) -> Refusal {
    Refusal {
        class: Class::Never,
        sentence: sentence.to_string(),
    }
}

fn classify_create(words: &[String]) -> Result<(Class, Kind, Option<Target>), Refusal> {
    let word = |at: usize| words.get(at).map(String::as_str);
    if word(1) == Some("role") {
        return Err(Refusal {
            class: Class::Never,
            sentence: ACCESS_SENTENCE.to_string(),
        });
    }
    let or_replace = word(1) == Some("or") && word(2) == Some("replace");
    let at = if or_replace { 3 } else { 1 };
    let class = if or_replace {
        Class::Destructive
    } else {
        Class::Change
    };
    match (word(at), word(at + 1)) {
        (Some("schema"), _) => Ok((class, "CREATE SCHEMA", target_after(words, at + 1, true))),
        (Some("table"), _) => {
            let kind = if has_as_query(words, at + 1) {
                "CREATE TABLE AS"
            } else {
                "CREATE TABLE"
            };
            Ok((class, kind, target_after(words, at + 1, false)))
        }
        (Some("view"), _) => Ok((class, "CREATE VIEW", target_after(words, at + 1, false))),
        (Some("materialized"), Some("view")) => Ok((
            class,
            "CREATE MATERIALIZED VIEW",
            target_after(words, at + 2, false),
        )),
        _ => Err(refusal(UNPARSED_SENTENCE)),
    }
}

fn classify_alter(words: &[String]) -> Result<(Class, Kind, Option<Target>), Refusal> {
    let word = |at: usize| words.get(at).map(String::as_str);
    let (schema_object, at) = match (word(1), word(2)) {
        (Some("table") | Some("view"), _) => (false, Some(2)),
        (Some("schema"), _) => (true, Some(2)),
        (Some("materialized"), Some("view")) => (false, Some(3)),
        _ => (false, None),
    };
    let target = at.and_then(|at| target_after(words, at, schema_object));
    if words.iter().any(|word| word == "drop") {
        return Ok((Class::Destructive, "ALTER", target));
    }
    let adds_or_renames = words.iter().any(|w| w == "add" || w == "rename");
    let set_properties = words
        .windows(2)
        .any(|pair| pair[0] == "set" && pair[1] == "properties");
    let maintains = words
        .iter()
        .position(|w| w == "execute")
        .and_then(|at| words.get(at + 1))
        .and_then(|token| procedure_name(token))
        .is_some_and(|name| MAINTENANCE.contains(&name.as_str()));
    if adds_or_renames || set_properties || maintains {
        Ok((Class::Change, "ALTER", target))
    } else {
        Err(refusal(UNPARSED_SENTENCE))
    }
}

/// `AS <query>` or `AS(<query>)` after a `CREATE TABLE` target.
fn has_as_query(words: &[String], from: usize) -> bool {
    words
        .iter()
        .skip(from)
        .any(|word| word == "as" || word.starts_with("as("))
}

/// The procedure's last name, lower-cased and unquoted: `system.optimize('gold')` -> `optimize`.
fn procedure_name(token: &str) -> Option<String> {
    let before_paren = token.split('(').next()?;
    let last = before_paren.trim_end_matches(',').rsplit('.').next()?;
    let name = last.trim_matches('"').trim().to_lowercase();
    (!name.is_empty()).then_some(name)
}

/// Read the target identifier after the statement's target keyword, skipping `IF [NOT] EXISTS`.
fn target_after(words: &[String], at: usize, schema_object: bool) -> Option<Target> {
    let mut at = at;
    match (
        words.get(at).map(String::as_str),
        words.get(at + 1).map(String::as_str),
        words.get(at + 2).map(String::as_str),
    ) {
        (Some("if"), Some("not"), Some("exists")) => at += 3,
        (Some("if"), Some("exists"), _) => at += 2,
        _ => {}
    }
    let token = words
        .get(at)?
        .split('(')
        .next()?
        .trim_end_matches(';')
        .trim_end_matches(',');
    let mut parts: Vec<String> = token
        .split('.')
        .map(|part| part.trim_matches('"').trim().to_lowercase())
        .collect();
    if parts.is_empty() || parts.iter().any(String::is_empty) || parts.len() > 3 {
        return None;
    }
    let mut target = Target::default();
    match parts.len() {
        1 => target.object = Some(parts.remove(0)),
        2 if schema_object => {
            target.catalog = Some(parts.remove(0));
            target.object = Some(parts.remove(0));
        }
        2 => {
            target.schema = Some(parts.remove(0));
            target.object = Some(parts.remove(0));
        }
        3 => {
            target.catalog = Some(parts.remove(0));
            target.schema = Some(parts.remove(0));
            target.object = Some(parts.remove(0));
        }
        _ => return None,
    }
    Some(target)
}

/// Whether a word appears at the top level (outside quotes and parentheses) of `text`.
fn has_top_level_word(text: &str, needle: &str) -> bool {
    let mut quote: Option<char> = None;
    let mut depth = 0usize;
    let mut word = String::new();
    for c in text.chars() {
        if let Some(q) = quote {
            if c == q {
                quote = None;
            }
            continue;
        }
        match c {
            '\'' | '"' => {
                if word.eq_ignore_ascii_case(needle) && depth == 0 {
                    return true;
                }
                word.clear();
                quote = Some(c);
            }
            '(' => {
                if word.eq_ignore_ascii_case(needle) && depth == 0 {
                    return true;
                }
                word.clear();
                depth += 1;
            }
            ')' => {
                if word.eq_ignore_ascii_case(needle) && depth == 0 {
                    return true;
                }
                word.clear();
                depth = depth.saturating_sub(1);
            }
            c if c.is_alphanumeric() || c == '_' => word.push(c),
            _ => {
                if word.eq_ignore_ascii_case(needle) && depth == 0 {
                    return true;
                }
                word.clear();
            }
        }
    }
    word.eq_ignore_ascii_case(needle) && depth == 0
}

/// Whether `sql` destroys data or changes the shape of a table or view: every
/// [`Class::Destructive`] statement (`DROP`, `TRUNCATE`, unguarded `DELETE`, `CREATE OR
/// REPLACE`, `ALTER … DROP`), plus `ALTER TABLE/VIEW … RENAME` and `ALTER TABLE … SET DATA
/// TYPE` (#4225). A statement that `statement_class` refuses is still checked for those two
/// `ALTER` forms, because `SET DATA TYPE` is not proposable yet but is still direct SQL.
pub(crate) fn is_schema_breaking(sql: &str) -> bool {
    match statement_class(sql) {
        Ok((Class::Destructive, _, _)) => true,
        Ok(_) => alter_changes_shape(sql),
        Err(refusal) if refusal.class == Class::Destructive => true,
        Err(_) => alter_changes_shape(sql),
    }
}

/// The target of a schema-breaking statement, including an `ALTER TABLE … SET DATA TYPE`
/// that `statement_class` refuses. `None` when `sql` is not schema-breaking or names no
/// target the parser can read.
pub(crate) fn schema_breaking_target(sql: &str) -> Option<Target> {
    if !is_schema_breaking(sql) {
        return None;
    }
    match statement_class(sql) {
        Ok((_, _, target)) if target.is_some() => target,
        _ => alter_target(sql),
    }
}

/// The words of one SQL statement, lower-cased, with comments and a trailing `;` removed.
/// `None` when the input holds more than one statement or no statement.
fn statement_words(sql: &str) -> Option<Vec<String>> {
    let (text, another) = crate::mcp::strip_comments(sql);
    if another {
        return None;
    }
    let statement = text.trim().trim_end_matches(';').trim();
    if statement.is_empty() {
        return None;
    }
    Some(
        statement
            .split_whitespace()
            .map(str::to_lowercase)
            .collect(),
    )
}

fn word_key(word: &str) -> &str {
    word.trim_matches(|c: char| !c.is_ascii_alphanumeric() && c != '_')
}

/// Whether an `ALTER TABLE`/`ALTER VIEW` statement renames the object or changes a column's
/// data type.
fn alter_changes_shape(sql: &str) -> bool {
    let Some(words) = statement_words(sql) else {
        return false;
    };
    if words.first().map(String::as_str) != Some("alter") {
        return false;
    }
    let at = match (
        words.get(1).map(String::as_str),
        words.get(2).map(String::as_str),
    ) {
        (Some("table") | Some("view"), _) => 2,
        (Some("materialized"), Some("view")) => 3,
        _ => return false,
    };
    let rename = words.iter().skip(at).any(|word| word_key(word) == "rename");
    let retype = words.windows(3).skip(at).any(|window| {
        word_key(&window[0]) == "set"
            && word_key(&window[1]) == "data"
            && word_key(&window[2]) == "type"
    });
    rename || retype
}

/// The target of an `ALTER TABLE`/`ALTER VIEW`/`ALTER MATERIALIZED VIEW` statement.
fn alter_target(sql: &str) -> Option<Target> {
    let words = statement_words(sql)?;
    if words.first().map(String::as_str) != Some("alter") {
        return None;
    }
    match (
        words.get(1).map(String::as_str),
        words.get(2).map(String::as_str),
    ) {
        (Some("table") | Some("view"), _) => target_after(&words, 2, false),
        (Some("materialized"), Some("view")) => target_after(&words, 3, false),
        _ => None,
    }
}

/// The production guard for a destructive or schema-breaking step: a caller who is neither
/// administrator nor catalog owner must name its catalog, and may not propose such a step
/// on a `production` catalog. Other statements, administrators and catalog owners are never
/// refused here.
pub(crate) fn destructive_refusal(
    schema_breaking: bool,
    target: Option<&Target>,
    is_admin: bool,
    is_owner: bool,
    catalog_environment: Option<&str>,
) -> Option<String> {
    if !schema_breaking || is_admin || is_owner {
        return None;
    }
    let Some(catalog) = target.and_then(|target| target.catalog.as_deref()) else {
        return Some(
            "a destructive or schema-breaking statement must name its catalog; the production check cannot be made"
                .to_string(),
        );
    };
    if catalog_environment == Some("production") {
        return Some(format!(
            "a destructive or schema-breaking statement on the production catalog {catalog} is proposed only by an administrator or the catalog owner"
        ));
    }
    None
}

#[cfg(test)]
mod tests {
    use super::*;

    fn ok(sql: &str) -> (Class, Kind, Option<Target>) {
        statement_class(sql).unwrap_or_else(|r| panic!("{sql}: refused: {}", r.sentence))
    }

    fn never(sql: &str, sentence: &str) {
        let refusal = statement_class(sql).expect_err(sql);
        assert_eq!(refusal.class, Class::Never, "{sql}");
        assert_eq!(refusal.sentence, sentence, "{sql}");
    }

    #[test]
    fn every_row_of_the_decision_table() {
        // `read`: never a plan step; the kind is its leading keyword.
        for (sql, kind) in [
            ("SELECT * FROM gold.orders", "SELECT"),
            ("WITH x AS (SELECT 1) SELECT * FROM x", "WITH"),
            ("SHOW TABLES FROM gold", "SHOW"),
            ("DESCRIBE gold.orders", "DESCRIBE"),
            ("EXPLAIN SELECT * FROM gold.orders", "EXPLAIN"),
            ("VALUES (1, 2)", "VALUES"),
            ("TABLE gold.orders", "TABLE"),
        ] {
            let (class, got, _) = ok(sql);
            assert_eq!((class, got), (Class::Read, kind), "{sql}");
        }

        // `change`.
        for (sql, kind) in [
            ("INSERT INTO bronze.shop.customers VALUES (1)", "INSERT"),
            ("update gold.orders set total = 0", "UPDATE"),
            ("DELETE FROM gold.orders WHERE id = 1", "DELETE"),
            (
                "MERGE INTO gold.orders t USING src s ON t.id = s.id",
                "MERGE",
            ),
            ("CREATE SCHEMA gold", "CREATE SCHEMA"),
            ("CREATE TABLE gold.orders (id bigint)", "CREATE TABLE"),
            (
                "CREATE TABLE gold.copy AS SELECT * FROM gold.orders",
                "CREATE TABLE AS",
            ),
            (
                "create table if not exists gold.copy as(SELECT 1)",
                "CREATE TABLE AS",
            ),
            ("CREATE VIEW gold.v AS SELECT 1", "CREATE VIEW"),
            (
                "CREATE MATERIALIZED VIEW gold.mv AS SELECT 1",
                "CREATE MATERIALIZED VIEW",
            ),
            ("ALTER TABLE gold.orders ADD COLUMN x int", "ALTER"),
            ("ALTER TABLE gold.orders RENAME TO gold.old_orders", "ALTER"),
            (
                "ALTER TABLE gold.orders SET PROPERTIES format_version = 2",
                "ALTER",
            ),
            (
                "ALTER TABLE gold.orders EXECUTE optimize(file_size_threshold => '10MB')",
                "ALTER",
            ),
            (
                "ALTER TABLE gold.orders EXECUTE expire_snapshots(retention_threshold => '7d')",
                "ALTER",
            ),
            (
                "ALTER TABLE gold.orders EXECUTE remove_orphan_files(retention_threshold => '7d')",
                "ALTER",
            ),
            (
                "COMMENT ON TABLE gold.orders IS 'one row per order'",
                "COMMENT",
            ),
            ("COMMENT ON COLUMN gold.orders.id IS 'the id'", "COMMENT"),
            (
                "REFRESH MATERIALIZED VIEW gold.mv",
                "REFRESH MATERIALIZED VIEW",
            ),
            ("CALL system.optimize('gold')", "CALL"),
            ("CALL system.expire_snapshots('gold')", "CALL"),
            ("CALL system.remove_orphan_files('gold')", "CALL"),
        ] {
            let (class, got, _) = ok(sql);
            assert_eq!((class, got), (Class::Change, kind), "{sql}");
        }

        // `destructive`.
        for (sql, kind) in [
            ("DROP TABLE gold.orders", "DROP"),
            ("drop view gold.v", "DROP"),
            ("DROP SCHEMA gold.foo", "DROP"),
            ("TRUNCATE TABLE gold.orders", "TRUNCATE"),
            ("DELETE FROM gold.orders", "DELETE"),
            ("ALTER TABLE gold.orders DROP COLUMN x", "ALTER"),
            (
                "ALTER TABLE gold.orders DROP PARTITION (dt = '2026-01-01')",
                "ALTER",
            ),
            (
                "CREATE OR REPLACE TABLE gold.copy AS SELECT 1",
                "CREATE TABLE AS",
            ),
            ("create or replace view gold.v AS SELECT 1", "CREATE VIEW"),
            (
                "CREATE OR REPLACE MATERIALIZED VIEW gold.mv AS SELECT 1",
                "CREATE MATERIALIZED VIEW",
            ),
            (
                "CREATE OR REPLACE TABLE gold.copy AS(SELECT * FROM gold.orders)",
                "CREATE TABLE AS",
            ),
        ] {
            let (class, got, _) = ok(sql);
            assert_eq!((class, got), (Class::Destructive, kind), "{sql}");
        }

        // `never`: access statements get the Catalog-resource sentence.
        for sql in [
            "GRANT SELECT ON gold.orders TO bob",
            "REVOKE SELECT ON gold.orders FROM bob",
            "SET ROLE admin",
            "SET SESSION AUTHORIZATION bob",
            "CREATE ROLE analyst",
            "DROP ROLE analyst",
        ] {
            never(sql, ACCESS_SENTENCE);
        }
        // Other `CALL`s and unparsed statements get the cannot-be-proposed sentence.
        for sql in [
            "CALL system.sync_partition_metadata('gold')",
            "SELECTED * FROM gold.orders",
            "VACUUM gold.orders",
            "ALTER TABLE gold.orders SET AUTHORIZATION bob",
        ] {
            never(sql, UNPARSED_SENTENCE);
        }
    }

    #[test]
    fn comments_case_parentheses_and_semicolons() {
        assert_eq!(
            ok("-- 50 new customers\nINSERT INTO bronze.shop.customers VALUES (1)"),
            (
                Class::Change,
                "INSERT",
                Some(Target {
                    catalog: Some("bronze".into()),
                    schema: Some("shop".into()),
                    object: Some("customers".into()),
                })
            )
        );
        assert_eq!(
            ok("/* a block comment */\n  DELETE FROM bronze.shop.customers"),
            (
                Class::Destructive,
                "DELETE",
                Some(Target {
                    catalog: Some("bronze".into()),
                    schema: Some("shop".into()),
                    object: Some("customers".into()),
                })
            )
        );
        assert_eq!(ok("  insert into t values (1);  ").1, "INSERT");
        assert_eq!(ok("(SELECT * FROM gold.orders)").0, Class::Read);
        // A `;` inside a literal is text, not a second statement.
        assert_eq!(ok("INSERT INTO t VALUES ('a;b');").0, Class::Change);
        // Two statements and an empty statement are refused.
        never(
            "INSERT INTO t VALUES (1); INSERT INTO t VALUES (2)",
            "one statement only",
        );
        never("   ", "the statement is empty");
        never("-- only a comment", "the statement is empty");
    }

    #[test]
    fn delete_without_a_top_level_where_is_destructive() {
        assert_eq!(ok("DELETE FROM gold.orders WHERE id = 1").0, Class::Change);
        assert_eq!(
            ok("DELETE FROM gold.orders WHERE id IN (SELECT id FROM gold.old)").0,
            Class::Change
        );
        assert_eq!(ok("DELETE FROM gold.orders").0, Class::Destructive);
        // A `WHERE` inside a subquery is not the DELETE's top-level WHERE.
        assert_eq!(
            ok("DELETE FROM gold.orders USING (SELECT * FROM gold.old WHERE id = 1) o").0,
            Class::Destructive
        );
        // A `WHERE` inside a literal is text.
        assert_eq!(
            ok("DELETE FROM gold.orders /* WHERE id = 1 */").0,
            Class::Destructive
        );
    }

    #[test]
    fn targets_parse_by_part_count() {
        let three = Target {
            catalog: Some("gold".into()),
            schema: Some("shop".into()),
            object: Some("orders".into()),
        };
        assert_eq!(
            ok("INSERT INTO gold.shop.orders VALUES (1)").2,
            Some(three.clone())
        );
        assert_eq!(
            ok("CREATE VIEW shop.v AS SELECT 1").2,
            Some(Target {
                catalog: None,
                schema: Some("shop".into()),
                object: Some("v".into()),
            })
        );
        assert_eq!(
            ok("UPDATE orders SET total = 0").2,
            Some(Target {
                catalog: None,
                schema: None,
                object: Some("orders".into()),
            })
        );
        // A schema statement's two parts are catalog and schema name.
        assert_eq!(
            ok("DROP SCHEMA gold.foo").2,
            Some(Target {
                catalog: Some("gold".into()),
                schema: None,
                object: Some("foo".into()),
            })
        );
        // Quoted mixed-case parts are unquoted and lower-cased.
        assert_eq!(
            ok("DELETE FROM \"Gold\".\"Shop\".\"Orders\" WHERE id = 1").2,
            Some(three)
        );
        assert_eq!(
            ok("UPDATE shop.orders SET total = 0").2,
            Some(Target {
                catalog: None,
                schema: Some("shop".into()),
                object: Some("orders".into()),
            })
        );
        assert_eq!(
            ok("CREATE TABLE gold.orders (id bigint)")
                .2
                .unwrap()
                .schema
                .as_deref(),
            Some("gold")
        );
    }

    #[test]
    fn schema_breaking_covers_destructive_rename_and_retype() {
        for sql in [
            "DROP TABLE gold.orders",
            "TRUNCATE TABLE gold.orders",
            "DELETE FROM gold.orders",
            "ALTER TABLE gold.orders DROP COLUMN x",
            "CREATE OR REPLACE TABLE gold.copy AS SELECT 1",
            "ALTER TABLE gold.orders RENAME TO gold.old_orders",
            "ALTER VIEW gold.v RENAME TO gold.w",
            "ALTER MATERIALIZED VIEW gold.mv RENAME TO gold.old_mv",
            "ALTER TABLE gold.orders ALTER COLUMN total SET DATA TYPE decimal(10, 2)",
            "ALTER TABLE gold.orders ALTER COLUMN total SET DATA TYPE varchar",
            "/* note */ ALTER TABLE gold.orders RENAME TO gold.old_orders;",
        ] {
            assert!(is_schema_breaking(sql), "{sql}");
        }
        for sql in [
            "SELECT * FROM gold.orders",
            "INSERT INTO gold.orders VALUES (1)",
            "UPDATE gold.orders SET total = 0",
            "DELETE FROM gold.orders WHERE id = 1",
            "CREATE TABLE gold.empty (id bigint)",
            "ALTER TABLE gold.orders ADD COLUMN x int",
            "ALTER TABLE gold.orders SET PROPERTIES format_version = 2",
            "ALTER SCHEMA gold RENAME TO old_gold",
            "COMMENT ON TABLE gold.orders IS 'note'",
            "VACUUM gold.orders",
        ] {
            assert!(!is_schema_breaking(sql), "{sql}");
        }
    }

    #[test]
    fn schema_breaking_target_reads_refused_alters_and_ignores_unqualified_and_other_sql() {
        assert_eq!(
            schema_breaking_target(
                "ALTER TABLE gold.shop.orders ALTER COLUMN total SET DATA TYPE decimal(10, 2)"
            ),
            Some(Target {
                catalog: Some("gold".into()),
                schema: Some("shop".into()),
                object: Some("orders".into()),
            })
        );
        assert_eq!(
            schema_breaking_target("ALTER TABLE orders RENAME TO old"),
            Some(Target {
                catalog: None,
                schema: None,
                object: Some("orders".into()),
            })
        );
        assert_eq!(schema_breaking_target("SELECT 1"), None);
    }

    #[test]
    fn destructive_refusal_table() {
        let production = Target {
            catalog: Some("gold".into()),
            schema: None,
            object: Some("orders".into()),
        };
        let no_catalog = Target {
            catalog: None,
            schema: Some("shop".into()),
            object: Some("orders".into()),
        };
        // destructive/schema-breaking + production + neither admin nor owner: refused.
        assert_eq!(
            destructive_refusal(true, Some(&production), false, false, Some("production")),
            Some(
                "a destructive or schema-breaking statement on the production catalog gold is proposed only by an administrator or the catalog owner"
                    .to_string()
            )
        );
        // + administrator: allowed.
        assert_eq!(
            destructive_refusal(true, Some(&production), true, false, Some("production")),
            None
        );
        // + catalog owner: allowed.
        assert_eq!(
            destructive_refusal(true, Some(&production), false, true, Some("production")),
            None
        );
        // + no environment + neither admin nor owner: allowed.
        assert_eq!(
            destructive_refusal(true, Some(&production), false, false, None),
            None
        );
        // + no catalog + neither admin nor owner: refused.
        assert_eq!(
            destructive_refusal(true, Some(&no_catalog), false, false, None),
            Some(
                "a destructive or schema-breaking statement must name its catalog; the production check cannot be made"
                    .to_string()
            )
        );
        assert_eq!(
            destructive_refusal(true, None, false, false, None),
            Some(
                "a destructive or schema-breaking statement must name its catalog; the production check cannot be made"
                    .to_string()
            )
        );
        // non-schema-breaking change + production + neither admin nor owner: allowed.
        assert_eq!(
            destructive_refusal(false, Some(&production), false, false, Some("production")),
            None
        );
    }
}
