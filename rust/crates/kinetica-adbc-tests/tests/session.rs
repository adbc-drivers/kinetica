// Copyright (c) 2026 ADBC Drivers Contributors
//
// Licensed under the Apache License, Version 2.0 (the "License");
// you may not use this file except in compliance with the License.
// You may obtain a copy of the License at
//
//     http://www.apache.org/licenses/LICENSE-2.0
//
// Unless required by applicable law or agreed to in writing, software
// distributed under the License is distributed on an "AS IS" BASIS,
// WITHOUT WARRANTIES OR CONDITIONS OF ANY KIND, either express or implied.
// See the License for the specific language governing permissions and
// limitations under the License.

//! Server sessions, which are what a connection's SQL `#name` temp tables
//! belong to. The client puts its session id in every request; the server
//! scopes the tables to it and says when one is held, and /drop/session is
//! what lets go. The instance and its login come from KI_URL, KI_USER and KI_PWD.
//!
//! Each test names its tables after a suffix of its own, so they do not
//! collide with each other or with anything else using the server.

use std::collections::HashMap;
use std::io::{BufRead, BufReader, Read, Write};
use std::net::{TcpListener, TcpStream};
use std::sync::{Arc, Mutex};

use adbc_core::options::{OptionDatabase, OptionValue};
use adbc_core::sync::{Connection, Database, Driver, Statement};
use adbc_driver_kinetica::KineticaDriver;
use arrow_array::Array;
use kinetica_adbc_tests::{clear_session_tables, drop_session, session_tables, unique_suffix};

/// The header a load balancer keys on to keep a connection on one server.
const AFFINITY_HEADER: &str = "ksessionid";

/// Opens a connection, with any extra database options the caller needs.
/// @return A connection to the instance under test
fn connect_with<I>(extra: I) -> adbc_driver_kinetica::KineticaConnection
where
    I: IntoIterator<Item = (OptionDatabase, OptionValue)>,
{
    let kinetica_adbc_tests::Login {
        url,
        user,
        password,
    } = kinetica_adbc_tests::login();

    let mut options = vec![
        (OptionDatabase::Uri, OptionValue::String(url)),
        (OptionDatabase::Username, OptionValue::String(user)),
        (OptionDatabase::Password, OptionValue::String(password)),
    ];
    options.extend(extra);

    let mut driver = KineticaDriver::default();

    driver
        .new_database_with_opts(options)
        .expect("database")
        .new_connection()
        .expect("connection")
}

/// @return A connection with a session of its own
fn connect() -> adbc_driver_kinetica::KineticaConnection {
    connect_with([])
}

/// Opens a connection to the given URL rather than the instance's own, with
/// the instance's login.
/// @return A connection through that URL
fn connect_through(url: &str) -> adbc_driver_kinetica::KineticaConnection {
    let kinetica_adbc_tests::Login { user, password, .. } = kinetica_adbc_tests::login();

    let mut driver = KineticaDriver::default();

    driver
        .new_database_with_opts([
            (OptionDatabase::Uri, OptionValue::String(url.to_string())),
            (OptionDatabase::Username, OptionValue::String(user)),
            (OptionDatabase::Password, OptionValue::String(password)),
        ])
        .expect("database")
        .new_connection()
        .expect("connection")
}

/// The headers of one request, by lower-cased name.
type Headers = HashMap<String, String>;

/// A relay in front of the instance under test that notes the headers of
/// every request it passes on. Nothing the server answers shows what it was
/// sent, so this is the only place a header can be read back.
struct Relay {
    /// Where to connect to go through it
    url: String,
    /// The headers of every request so far, in order
    seen: Arc<Mutex<Vec<Headers>>>,
}

impl Relay {
    /// Starts relaying to the instance `KI_URL` names, which has to be plain
    /// HTTP: the relay reads the requests.
    /// @return The relay, listening
    fn start() -> Self {
        let upstream = kinetica_adbc_tests::url();
        let rest = upstream
            .strip_prefix("http://")
            .expect("the relay reads plain HTTP, so KI_URL must be http://");
        let (authority, path) = match rest.find('/') {
            Some(at) => (rest[..at].to_string(), rest[at..].to_string()),
            None => (rest.to_string(), String::new()),
        };

        let listener = TcpListener::bind("127.0.0.1:0").expect("a port");
        let port = listener.local_addr().expect("an address").port();
        let url = format!("http://127.0.0.1:{port}{path}");

        let seen = Arc::new(Mutex::new(Vec::new()));
        let noted = seen.clone();

        std::thread::spawn(move || {
            for stream in listener.incoming() {
                let Ok(stream) = stream else { break };
                let authority = authority.clone();
                let noted = noted.clone();

                std::thread::spawn(move || relay(stream, &authority, &noted));
            }
        });

        Self { url, seen }
    }

    /// @return The headers of every request relayed so far
    fn seen(&self) -> Vec<Headers> {
        self.seen.lock().expect("the relay's notes").clone()
    }
}

/// Reads one HTTP/1.1 message head off the stream.
/// @return The first line and the headers by lower-cased name, or `None` at
///         the end of the stream
fn read_head(reader: &mut BufReader<TcpStream>) -> Option<(String, Headers)> {
    let mut first = String::new();
    if reader.read_line(&mut first).ok()? == 0 {
        return None;
    }

    let mut headers = Headers::new();
    loop {
        let mut line = String::new();
        if reader.read_line(&mut line).ok()? == 0 || line == "\r\n" {
            break;
        }
        if let Some((name, value)) = line.split_once(':') {
            headers.insert(name.trim().to_lowercase(), value.trim().to_string());
        }
    }

    Some((first.trim_end().to_string(), headers))
}

/// Reads a message body of the length its headers give.
/// @return The body
fn read_body(reader: &mut BufReader<TcpStream>, headers: &Headers) -> Vec<u8> {
    let length = headers
        .get("content-length")
        .and_then(|value| value.parse().ok())
        .unwrap_or(0);
    let mut body = vec![0; length];
    reader.read_exact(&mut body).expect("the body");
    body
}

/// Carries every request on one client stream to the upstream and its
/// answer back, noting each request's headers. Returns when the client
/// hangs up.
fn relay(client: TcpStream, authority: &str, noted: &Mutex<Vec<Headers>>) {
    let mut from_client = BufReader::new(client.try_clone().expect("the request can be read"));
    let mut to_client = client;

    let server = TcpStream::connect(authority).expect("the instance");
    let mut from_server = BufReader::new(server.try_clone().expect("the answer can be read"));
    let mut to_server = server;

    while let Some((request, headers)) = read_head(&mut from_client) {
        let body = read_body(&mut from_client, &headers);
        noted
            .lock()
            .expect("the relay's notes")
            .push(headers.clone());

        // Forwarded as it came, but addressed to the instance.
        let mut head = format!("{request}\r\nHost: {authority}\r\n");
        for (name, value) in &headers {
            if name != "host" {
                head.push_str(&format!("{name}: {value}\r\n"));
            }
        }
        head.push_str("\r\n");

        if to_server.write_all(head.as_bytes()).is_err() || to_server.write_all(&body).is_err() {
            break;
        }

        let Some((status, headers)) = read_head(&mut from_server) else {
            break;
        };
        let body = read_body(&mut from_server, &headers);

        let mut head = format!("{status}\r\n");
        for (name, value) in &headers {
            head.push_str(&format!("{name}: {value}\r\n"));
        }
        head.push_str("\r\n");

        if to_client.write_all(head.as_bytes()).is_err() || to_client.write_all(&body).is_err() {
            break;
        }
    }
}

/// @return A connection sharing the session the caller names
fn connect_to_session(session_id: &str) -> adbc_driver_kinetica::KineticaConnection {
    connect_with([(
        OptionDatabase::Other(adbc_driver_kinetica::options::SESSION_ID.to_string()),
        OptionValue::String(session_id.to_string()),
    )])
}

/// Runs a statement that changes something.
fn run(connection: &mut adbc_driver_kinetica::KineticaConnection, sql: &str) {
    let mut statement = connection.new_statement().expect("statement");
    statement.set_sql_query(sql).expect("query");
    statement.execute_update().expect("run");
}

/// Reads an INTEGER column of a query, in the order the query gave it.
/// @return Those values
fn ints(connection: &mut adbc_driver_kinetica::KineticaConnection, sql: &str) -> Vec<i32> {
    let mut statement = connection.new_statement().expect("statement");
    statement.set_sql_query(sql).expect("query");

    statement
        .execute()
        .expect("execute")
        .flat_map(|batch| {
            let batch = batch.expect("batch");
            let column = batch.column(0);
            let values = column
                .as_any()
                .downcast_ref::<arrow_array::Int32Array>()
                .unwrap_or_else(|| panic!("an INTEGER, got {}", column.data_type()))
                .clone();

            (0..values.len()).map(move |row| values.value(row))
        })
        .collect()
}

#[test]
#[cfg_attr(
    not(kinetica_server),
    ignore = "set KI_URL, KI_USER and KI_PWD to run against a Kinetica"
)]
fn each_connection_has_its_own_session() {
    // Two connections creating the same #name must not collide: before
    // sessions both were <user>_foo, so the second CREATE found the first.
    let suffix = unique_suffix();
    let table = format!("#own_{suffix}");

    let mut a = connect();
    let mut b = connect();

    run(&mut a, &format!("CREATE TABLE {table} (a INT)"));
    run(&mut b, &format!("CREATE TABLE {table} (a INT)"));
    run(&mut a, &format!("INSERT INTO {table} VALUES (1)"));
    run(&mut b, &format!("INSERT INTO {table} VALUES (2)"));

    assert_eq!(ints(&mut a, &format!("SELECT a FROM {table}")), vec![1]);
    assert_eq!(ints(&mut b, &format!("SELECT a FROM {table}")), vec![2]);

    // A table each, under the mangled names the sessions give them
    assert_eq!(
        session_tables(&format!("own_{suffix}")).len(),
        2,
        "a physical table per session"
    );

    drop(a);
    drop(b);
    clear_session_tables(&format!("own_{suffix}"));
}

#[test]
#[cfg_attr(
    not(kinetica_server),
    ignore = "set KI_URL, KI_USER and KI_PWD to run against a Kinetica"
)]
fn closing_a_connection_drops_its_temp_tables() {
    // Without this the tables sit there until the server's idle sweep takes
    // them, an hour later by default and never where the timeout is 0.
    let suffix = unique_suffix();
    let table = format!("#closed_{suffix}");
    let ending = format!("closed_{suffix}");

    let mut connection = connect();
    run(&mut connection, &format!("CREATE TABLE {table} (a INT)"));
    run(&mut connection, &format!("INSERT INTO {table} VALUES (1)"));

    assert_eq!(session_tables(&ending).len(), 1, "the table while open");

    drop(connection);

    assert!(
        session_tables(&ending).is_empty(),
        "closing drops the session's tables, found {:?}",
        session_tables(&ending)
    );
}

#[test]
#[cfg_attr(
    not(kinetica_server),
    ignore = "set KI_URL, KI_USER and KI_PWD to run against a Kinetica"
)]
fn a_named_session_is_shared_and_left_to_the_caller() {
    // What kinetica.session_id is for: connections that share temp
    // tables, and a session the caller drops itself.
    let suffix = unique_suffix();
    let session_id = format!("adbc-{suffix}");
    let table = format!("#named_{suffix}");
    let ending = format!("named_{suffix}");

    let mut a = connect_to_session(&session_id);
    run(&mut a, &format!("CREATE TABLE {table} (a INT)"));
    run(&mut a, &format!("INSERT INTO {table} VALUES (1), (2)"));

    // The second connection reaches the first one's table, which is the point
    let mut b = connect_to_session(&session_id);
    assert_eq!(
        ints(&mut b, &format!("SELECT a FROM {table} ORDER BY a")),
        vec![1, 2],
        "a shared session's table"
    );

    // One physical table, not one per connection
    assert_eq!(
        session_tables(&ending).len(),
        1,
        "one table for the session"
    );

    // Closing them leaves it: the session is the caller's to drop
    drop(a);
    drop(b);
    assert_eq!(
        session_tables(&ending).len(),
        1,
        "a named session survives the connections that used it"
    );

    clear_session_tables(&ending);
}

#[test]
#[cfg_attr(
    not(kinetica_server),
    ignore = "set KI_URL, KI_USER and KI_PWD to run against a Kinetica"
)]
fn a_named_session_is_dropped_by_the_caller() {
    // The other half of leaving a named session alone: what the caller is
    // expected to do instead has to actually clear the tables the driver
    // made, which is the only way they ever go.
    let suffix = unique_suffix();
    let session_id = format!("adbc-{suffix}");
    let table = format!("#dropped_{suffix}");
    let ending = format!("dropped_{suffix}");

    let mut connection = connect_to_session(&session_id);
    run(&mut connection, &format!("CREATE TABLE {table} (a INT)"));
    run(&mut connection, &format!("INSERT INTO {table} VALUES (9)"));
    drop(connection);

    assert_eq!(
        session_tables(&ending).len(),
        1,
        "closing leaves a named session's table"
    );

    assert!(
        drop_session(&session_id),
        "the caller drops its own session"
    );

    assert!(
        session_tables(&ending).is_empty(),
        "/drop/session clears what the driver made, found {:?}",
        session_tables(&ending)
    );

    // And the name is free again, rather than the table lingering invisibly
    let mut again = connect_to_session(&session_id);
    run(&mut again, &format!("CREATE TABLE {table} (a INT)"));
    assert_eq!(
        ints(&mut again, &format!("SELECT a FROM {table}")),
        Vec::<i32>::new(),
        "a fresh table under the same name"
    );
    drop(again);

    assert!(drop_session(&session_id), "drop the session again");
    clear_session_tables(&ending);
}

#[test]
#[cfg_attr(
    not(kinetica_server),
    ignore = "set KI_URL, KI_USER and KI_PWD to run against a Kinetica"
)]
fn a_named_session_is_read_back() {
    let suffix = unique_suffix();
    let session_id = format!("adbc-{suffix}");

    let url = kinetica_adbc_tests::url();
    let mut driver = KineticaDriver::default();
    let database = driver
        .new_database_with_opts([
            (OptionDatabase::Uri, OptionValue::String(url)),
            (
                OptionDatabase::Other(adbc_driver_kinetica::options::SESSION_ID.to_string()),
                OptionValue::String(session_id.clone()),
            ),
        ])
        .expect("database");

    use adbc_core::Optionable;
    assert_eq!(
        database
            .get_option_string(OptionDatabase::Other(
                adbc_driver_kinetica::options::SESSION_ID.to_string()
            ))
            .expect("the session id"),
        session_id
    );
}

#[test]
#[cfg_attr(
    not(kinetica_server),
    ignore = "set KI_URL, KI_USER and KI_PWD to run against a Kinetica"
)]
fn every_connection_tells_a_load_balancer_which_it_is() {
    // A load balancer keyed on the header keeps a connection on the server
    // that holds its session; without it, the next request could go to a
    // server that has never heard of the connection's #name tables.
    let relay = Relay::start();

    let mut a = connect_through(&relay.url);
    assert_eq!(ints(&mut a, "SELECT 1"), vec![1]);

    let seen = relay.seen();
    assert!(!seen.is_empty(), "the connection went through the relay");

    // Named, never shown: one of them is the login.
    let value = |headers: &Headers| {
        headers.get(AFFINITY_HEADER).cloned().unwrap_or_else(|| {
            let mut names: Vec<_> = headers.keys().cloned().collect();
            names.sort();
            panic!("every request carries {AFFINITY_HEADER}; this one had {names:?}")
        })
    };
    let first = value(&seen[0]);
    uuid::Uuid::parse_str(&first).expect("the value is a UUID");
    for headers in &seen {
        assert_eq!(value(headers), first, "one value for the connection's life");
    }

    // Another connection is another value, or the balancer would put every
    // connection on one server.
    let mut b = connect_through(&relay.url);
    assert_eq!(ints(&mut b, "SELECT 1"), vec![1]);

    let later = relay.seen();
    let second = value(later.last().expect("the second connection's requests"));
    assert_ne!(second, first, "a value of each connection's own");

    drop(a);
    drop(b);
}
