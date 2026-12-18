use std::collections::BTreeMap;

use super::{CacheTableShape, split_sql_statements, validate_cache_schema};

const TABLES: &[&str] = &[
    "general",
    "trader",
    "account",
    "account_event",
    "client",
    "strategy",
    "currency",
    "instrument",
    "order",
    "order_event",
    "order_position_index",
    "position",
    "position_event",
    "trade",
    "quote",
    "bar",
    "signal",
    "custom",
];

#[derive(Default, Debug, PartialEq, Eq)]
struct Table {
    columns: BTreeMap<String, (String, bool)>,
    key: Vec<String>,
    foreign_keys: Vec<String>,
}

#[derive(Default)]
struct Schema {
    tables: BTreeMap<String, Table>,
    replay: Option<String>,
}

fn identifier(name: &str) -> String {
    name.trim()
        .rsplit('.')
        .next()
        .unwrap()
        .trim_matches('"')
        .to_string()
}

fn parenthesized(text: &str) -> &str {
    text.split_once('(').unwrap().1.split(')').next().unwrap()
}

fn column_names(text: &str) -> Vec<String> {
    parenthesized(text).split(',').map(identifier).collect()
}

fn foreign_key(columns: &[String], reference: &str) -> String {
    let target = reference.split('(').next().unwrap();
    let action = if reference.contains("ON DELETE CASCADE") {
        "c"
    } else {
        "a"
    };
    format!(
        "{}->{}({}):{action}",
        columns.join(","),
        identifier(target),
        column_names(reference).join(",")
    )
}

fn ddl_items(body: &str) -> Vec<&str> {
    let mut depth = 0;
    let mut quoted = false;
    let mut start = 0;
    let mut items = Vec::new();
    for (index, c) in body.char_indices() {
        if c == '\'' {
            quoted = !quoted;
        }
        if !quoted {
            if c == '(' {
                depth += 1;
            }
            if c == ')' {
                depth -= 1;
            }
            if c == ',' && depth == 0 {
                items.push(body[start..index].trim());
                start = index + 1;
            }
        }
    }
    items.push(body[start..].trim());
    items
}

impl Table {
    fn add_definition(&mut self, definition: &str) {
        if definition.starts_with("PRIMARY KEY") || definition.starts_with("CONSTRAINT") {
            assert!(definition.contains("PRIMARY KEY"), "{definition}");
            self.key = column_names(definition);
        } else if definition.starts_with("FOREIGN KEY") {
            let (source, target) = definition.split_once("REFERENCES").unwrap();
            self.foreign_keys
                .push(foreign_key(&column_names(source), target));
        } else {
            let mut words = definition.split_whitespace();
            let name = identifier(words.next().unwrap());
            let kind = words.next().unwrap().to_lowercase();
            let kind = match kind.as_str() {
                "integer" => "int4",
                "bigint" | "bigserial" => "int8",
                "boolean" => "bool",
                "text[]" => "_text",
                "double" => "float8",
                other => other,
            }
            .to_string();
            self.columns
                .insert(name.clone(), (kind, definition.contains("NOT NULL")));
            if definition.contains("PRIMARY KEY") {
                self.key = vec![name.clone()];
            }
            if let Some((_, reference)) = definition.split_once("REFERENCES") {
                self.foreign_keys.push(foreign_key(&[name], reference));
            }
        }
    }

    fn finalize(&mut self) {
        for column in &self.key {
            self.columns.get_mut(column).unwrap().1 = true;
        }
        self.foreign_keys.sort();
    }
}

impl Schema {
    fn from_ddl(sql: &str) -> Self {
        let mut schema = Self::default();
        for statement in split_sql_statements(sql) {
            let statement = statement.trim();
            if statement.starts_with("CREATE TABLE IF NOT EXISTS") {
                let head = statement.split('(').next().unwrap();
                let name = identifier(head.split_whitespace().last().unwrap());
                if !TABLES.contains(&name.as_str()) {
                    continue;
                }
                let body = statement.split_once('(').unwrap().1;
                let body = &body[..body.rfind(')').unwrap()];
                let table = schema.tables.entry(name).or_default();
                for definition in ddl_items(body) {
                    table.add_definition(definition);
                }
            } else if statement.starts_with("CREATE INDEX ")
                && statement.contains("idx_position_event_position_id")
            {
                schema.replay = Some(column_names(statement).join(","));
            }
        }
        for table in schema.tables.values_mut() {
            table.finalize();
        }
        schema
    }

    fn migrate(&mut self, sql: &str) {
        for statement in split_sql_statements(sql) {
            let statement = statement.trim();
            if statement.starts_with("DO $$") {
                assert!(statement.contains("c.contype='f'"), "{statement}");
                assert!(statement.contains("DROP CONSTRAINT"), "{statement}");
                for name in statement
                    .split('\'')
                    .filter(|part| part.starts_with("public."))
                {
                    self.tables
                        .get_mut(&identifier(name))
                        .unwrap()
                        .foreign_keys
                        .clear();
                }
            } else if let Some(alter) = statement.strip_prefix("ALTER TABLE ") {
                let (name, action) = alter.split_once(' ').unwrap();
                let table = self.tables.get_mut(&identifier(name)).unwrap();
                if action.starts_with("DROP CONSTRAINT") {
                    assert!(action.contains("_pkey"), "{action}");
                    table.key.clear();
                } else if let Some(definition) = action.strip_prefix("ADD COLUMN ") {
                    table.add_definition(definition.trim_end_matches(';'));
                } else if action.starts_with("ADD PRIMARY KEY") {
                    table.key = column_names(action);
                } else if action.starts_with("ADD FOREIGN KEY") {
                    table.add_definition(action.strip_prefix("ADD ").unwrap());
                } else if let Some(column) = action.strip_prefix("ALTER COLUMN ") {
                    let name = column.split_whitespace().next().unwrap();
                    assert!(column.contains("SET NOT NULL"), "{action}");
                    table.columns.get_mut(name).unwrap().1 = true;
                } else {
                    panic!("unmodeled migration DDL: {statement}");
                }
            } else if statement.starts_with("DROP INDEX public.idx_position_event_position_id") {
                self.replay = None;
            } else if statement.starts_with("CREATE INDEX ")
                && statement.contains("idx_position_event_position_id")
            {
                self.replay = Some(column_names(statement).join(","));
            }
        }
        for table in self.tables.values_mut() {
            table.finalize();
        }
    }

    fn catalog(&self) -> Vec<CacheTableShape> {
        self.tables
            .iter()
            .map(|(name, table)| {
                let column_shape = |(kind, required): &(String, bool)| {
                    format!("{kind}:{}", if *required { "NO" } else { "YES" })
                };
                (
                    name.clone(),
                    table.columns.get("trader_id").map(column_shape),
                    table.key.join(","),
                    table.foreign_keys.clone(),
                    table
                        .columns
                        .iter()
                        .map(|(name, column)| format!("{name}:{}", column_shape(column)))
                        .collect::<Vec<_>>()
                        .join(","),
                )
            })
            .collect()
    }
}

#[test]
fn schema_validation_matches_fresh_ddl_and_real_migration_statements() {
    let fresh = Schema::from_ddl(include_str!("../../../../schema/sql/tables.sql"));
    let mut migrated = Schema::from_ddl(include_str!("cache_st46.sql"));
    assert_eq!(fresh.tables.len(), 18);
    assert_eq!(migrated.tables.len(), 18);
    validate_cache_schema(&migrated.catalog(), migrated.replay.as_deref(), false).unwrap();
    migrated.migrate(include_str!(
        "../../../../schema/sql/migrations/20261218_cache_owners.sql"
    ));
    assert_eq!(fresh.tables, migrated.tables);
    assert_eq!(fresh.replay, migrated.replay);
    validate_cache_schema(&fresh.catalog(), fresh.replay.as_deref(), true).unwrap();
    validate_cache_schema(&migrated.catalog(), migrated.replay.as_deref(), true).unwrap();
}

#[test]
fn ownership_validation_refuses_owner_key_fk_and_index_drift_but_allows_unrelated_columns() {
    let schema = Schema::from_ddl(include_str!("../../../../schema/sql/tables.sql"));
    let catalog = schema.catalog();
    for index in 0..catalog.len() {
        let mut changed = catalog.clone();
        changed.remove(index);
        assert!(validate_cache_schema(&changed, schema.replay.as_deref(), true).is_err());
        let mut changed = catalog.clone();
        changed[index].2 = "wrong_key".into();
        assert!(validate_cache_schema(&changed, schema.replay.as_deref(), true).is_err());
        let mut changed = catalog.clone();
        changed[index].1 = Some("text:YES".into());
        assert!(validate_cache_schema(&changed, schema.replay.as_deref(), true).is_err());
        let mut changed = catalog.clone();
        changed[index].3.push("wrong_fk".into());
        assert!(validate_cache_schema(&changed, schema.replay.as_deref(), true).is_err());
        let mut changed = catalog.clone();
        changed[index].4.push_str(",extra_column:text:YES");
        validate_cache_schema(&changed, schema.replay.as_deref(), true).unwrap();
    }
    assert!(validate_cache_schema(&catalog, None, true).is_err());
    assert!(validate_cache_schema(&catalog, Some("position_id,event_sequence"), true).is_err());
}
