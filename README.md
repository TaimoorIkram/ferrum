![Ferrum Banner](.imgs/branding/banner.png)

<p align="center">
  <img src="https://img.shields.io/badge/Rust-000000?style=flat-square&logo=rust&logoColor=white" alt="Rust" />
  <img src="https://img.shields.io/badge/Platform-Windows%20%7C%20Linux-4B5563?style=flat-square" alt="Platform Windows Linux" />
</p>

# The Ferrum Database Engine

Ferrum (_latin for Iron, hence the symbol Fe_) engine is a very small project aimed to be a fairly good implementation of a database management system.

## Table of Contents

For faster navigation please use the following links.

1. [Main Features](#main-features)
2. [Starting the Engine](#starting-the-engine)
3. [Your First Queries](#your-first-queries)
4. [The `Issues` Section in Doc Comments](#the-issues-section-in-doc-comments)
5. [Project Structure](#project-structure)
6. [System Architecture](#system-architecture)
7. [Diving Deeper](#diving-deeper)

_Read till the end for a `¯\_(ツ)_/¯` moment._

## Main Features

A lot has happened since the early version of this README, here is a list of all the stuff I managed to implement by hand so far.

- SQL support (MySQL dialect): `CREATE/DROP TABLE`, `INSERT`, `SELECT`, `UPDATE`, `DELETE`
- `WHERE` filtering, `ORDER BY`, aggregates (`COUNT`, `MIN`, `MAX`) with aliases
- `INNER` and `LEFT JOIN`
- Primary keys with hash indexing, and foreign key enforcement
- Multiple databases with a registry, sessions, and command history
- Disk persistence: data is saved on exit and restored on startup
- Interactive CLI with logging (`.env` configurable)

## Starting the Engine

> **IMPORTANT**: _For the setup to work, you must have `cargo` Rust toolkit installed in your system. See [here](https://rust-lang.org/learn/get-started/) for clear instructions on installing Rust._

0. Make sure you have `cargo` installed and working. You can check this by typing `cargo --version` in your terminal. If it prints the version, you're good to go.
1. Clone the repo and `cd` into it.
2. Copy `.env.example` as `.env` and fill out any missing values. The filled values are recommended specifications so you can directly use them. Follow instructions, if any, in the description of the env variable.
3. In the terminal type `cargo r client` to build and start the engine in `client` mode. The `server` mode is currently not the main focus of the project. After you see the line `ferrum >` awaiting your input, you can type anything!

![Ferrum Client Interface](.imgs/cli/client.png)

What you type is checked to see if it is an engine command. Otherwise, it is treated as an SQL statement. Currently, the engine supports only MySQL dialect but this will be customizable later.

## Your First Queries

Get to know the engine better by running the following statements one by one or together in one go.

The statements below are written in SQL and can be pasted directly into the engine. You can also write your own queries to test the engine. For now, the system supports only the MySQL dialiect. For more details on MySQL syntax, please refer to the [MySQL Documentation](https://dev.mysql.com/doc/).

> **CAUTION**: _The engine supports writing multi-line SQL statements but **without line breaks**. On Ubuntu, you see the following prompt. Click on the **Paste as One Line** option._
![Paste as One Line](.imgs/cli/paste_as_one_line.png)

```sql
CREATE DATABASE cli_user_database;
USE cli_user_database;
CREATE TABLE people (cnic VARCHAR(30) PRIMARY KEY, name VARCHAR(30), age INT);
CREATE TABLE location (id INT PRIMARY KEY, cnic VARCHAR(30), address VARCHAR(100), FOREIGN KEY (cnic) REFERENCES people(cnic));
INSERT INTO people VALUES
("3840347514515", "Ahsan", 22),
("3840347514516", "Ali", 21),
("3840347514517", "Ahmed", 23),
("3840347514518", "Hassan", 24),
("3840347514519", "Usman", 22),
("3840347514520", "Bilal", 25),
("3840347514521", "Hamza", 20),
("3840347514522", "Fahad", 23),
("3840347514523", "Zain", 21),
("3840347514524", "Saad", 26),
("3840347514525", "Imran", 24),
("3840347514526", "Noman", 22),
("3840347514527", "Farhan", 27),
("3840347514528", "Danish", 23),
("3840347514529", "Kashif", 25);
INSERT INTO location VALUES
(1, "3840347514515", "Wah Cantt"),
(2, "3840347514517", "Sargodha");
SELECT * FROM people;
SELECT name, address FROM people INNER JOIN location ON people.cnic = location.cnic ORDER BY name ASC;
```

The end result of the above queries should look like this:

![Ferrum Query Result](.imgs/cli/inner_join.png)

## The `Issues` Section in Doc Comments

Throughout the code, you will see comments, regarding design descriptions, which are a fade overview of my intent to implement things in the structs and methods. In those comments, there is a specific section I want to throw some light on and that is the "Issues" section.

The "Issues" section is written not to point out defects, but to indicate the future improvements so I do not forget. They will, at some point in time, be resolved and integrated into the system. Right now, building a foundation is more important. Having a list of what else to look forward to, in addition to future design bugs coming out of the foundation design, it is important to keep a list of these things by the side. That is exactly what this section is about.

## Project Structure

Structure is key and so currently, the project progresses in the following directory structure. Please note that only important files of this repo are highlighted.

<details>
<summary>Click me to see the file structure!</summary>

```
ferrum
├── Cargo.toml
├── src
│   ├── main.rs
│   ├── lib.rs
│   ├── cli
│   │   ├── mod.rs
│   │   ├── parsers.rs
│   │   ├── splash_screen.rs
│   │   └── ...
│   ├── config
│   │   └── mod.rs
│   ├── errors
│   │   └── mod.rs
│   ├── functions
│   │   ├── aggregators
│   │   ├── mod.rs
│   │   └── scalars
│   ├── logging
│   │   ├── mod.rs
│   │   ├── logger.rs
│   │   └── ...
│   ├── persistence
│   │   ├── database.rs
│   │   ├── table.rs
│   │   ├── schema.rs
│   │   └── ...
│   ├── serialization
│   │   ├── mod.rs
│   │   ├── deserializers.rs
│   │   └── serializers.rs
│   └── sessions
│       ├── mod.rs
│       └── session.rs
└── tests
    ├── mod.rs
    └── persistence
        ├── mod.rs
        ├── database.rs
        └── table.rs
```
</details>

## System Architecture

![System Architecture](.imgs/diagrams/overall_arch.png)

Ferrum starts by loading its configuration and initializing logging, then launches the client REPL. The REPL records commands in the session and routes built-in commands—such as `help`, `history`, and `corrode`—directly. Other input is parsed as SQL using the MySQL dialect; the resulting AST goes to the SQL executor, which uses the session’s active database context to perform operations and calls built-in scalar or aggregate functions when needed.

The data lives in an in-memory registry of databases, each containing tables with schemas, rows, and primary-key indexes. When the client starts, Ferrum restores that registry from a JSON file if one exists; when the session ends, it serializes the registry back to disk. Configuration and logging support the application across these steps. The server entry point exists, but server mode is not currently implemented.

## Diving Deeper

If you have made it this far, thank you so much for your interest in my small learning project! For a more detailed look into the insides, please look at the following documentations I have written. I will write down more stuff as the project expands and gets more complex with more design decisions involved.

- [System Architecture](docs/SYSTEM_ARCHITECTURE.md)
- [Functions API](docs/FUNCTIONS_API.md)


## A `¯\_(ツ)_/¯` Moment

If you have any feature suggestion, feel free to leave them as an issue. Maybe I'll implement some of the easier ones, who knows...

_If you like the progress and direction of the project so far, leaving a ⭐ would boost my morale a lot :)_

*P.S. Rust corrodes Ferrum lol.*