/*
 *  SPDX-License-Identifier: Apache-2.0
 *
 *  Copyright The original authors
 *
 *  Licensed under the Apache Software License version 2.0, available at http://www.apache.org/licenses/LICENSE-2.0
 */
package dev.hardwood;

import java.sql.Connection;
import java.sql.DriverManager;
import java.sql.SQLException;

import org.duckdb.DuckDBConnection;

/// The in-memory DuckDB database the differential tests query. Opening a database takes several
/// times as long as a query of theirs, so the test JVM opens one, and each test connects to it.
///
/// The tests share its catalog and settings: a test that creates a table or sets an option of the
/// database opens a database of its own.
public final class DuckDb {

    private static DuckDBConnection database;

    private DuckDb() {
    }

    /// A new connection to the database, for the caller to close.
    public static synchronized Connection connect() throws SQLException {
        if (database == null) {
            database = DriverManager.getConnection("jdbc:duckdb:").unwrap(DuckDBConnection.class);
        }
        return database.duplicate();
    }
}
