![Ferrum Banner](https://github.com/TaimoorIkram/ferrum/blob/main/.imgs/fe_banner.png?raw=true)

# The Ferrum Database Engine

Ferrum (_latin for Iron, hence the symbol Fe_) engine is a very small project aimed to be a fairly good implementation of a database management system.

## Main Features

A lot has happened since the early version of this README, here is a list of all the stuff I managed to implement by hand so far.

- SQL support (MySQL dialect): `CREATE/DROP TABLE`, `INSERT`, `SELECT`, `UPDATE`, `DELETE`
- `WHERE` filtering, `ORDER BY`, aggregates (`COUNT`, `MIN`, `MAX`) with aliases
- `INNER` and `LEFT JOIN`
- Primary keys with hash indexing, and foreign key enforcement
- Multiple databases with a registry, sessions, and command history
- Disk persistence: data is saved on exit and restored on startup
- Interactive CLI with logging (`.env` configurable)

### Upcoming Features

At the time of updating this README, the following issues were being tackled.

- Transactions, `GROUP BY`, `RIGHT`/`FULL JOIN`
- Cascading foreign key actions
- Multi-threaded reads, server mode

### Broader Horizons

As a broad list of what I want it to be, the original list of features from older README is here for my reference.

- A user friendly CLI interface with query processing.
- Feature-rich CLI tool.
- Quick data reads over large datasets with multi-threading.

## Starting the Engine

In the terminal type `cargo r client` to build and start the engine in `client` mode. The `server` mode is currently not the main focus of the project. After you see the line `ferrum >` awaiting your input, you can type anything!

> **IMPORTANT**: _Make sure to copy `.env.example` as `.env` and fill out any missing values. The filled values are recommended specifications so you can directly use them. Follow instructions, if any, in the description of the env variable. Then run `cargo r client`._

![Ferrum Client Interface](https://github.com/TaimoorIkram/ferrum/blob/main/.imgs/fe_cli_client.png?raw=true)

What you type is checked to see if it is an engine command. Otherwise, it is treated as an SQL statement. Currently, the engine supports only MySQL dialect but this will be customizable later.

## Your First Queries

Get to know the engine better by running the following statements one by one or together in one go.

>**CAUTION**: _The engine supports writing multi-line SQL statements but **without line breaks**, so please use **Ctrl + Shift + V** to paste the text as a single line._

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
SELECT name, address FROM people LEFT JOIN location ON people.cnic = location.cnic;
SELECT name, address FROM people INNER JOIN location ON people.cnic = location.cnic;
SELECT name, address FROM people LEFT JOIN location ON people.cnic = location.cnic ORDER BY name ASC;
```

## The `Issues` Section in Doc Comments

Throughout the code, you will see comments, regarding design descriptions, which are a fade overview of my intent to implement things in the structs and methods. In those comments, there is a specific section I want to throw some light on and that is the "Issues" section.

The "Issues" section is written not to point out defects, but to indicate the future improvements so I do not forget. They will, at some point in time, be resolved and integrated into the system. Right now, building a foundation is more important. Having a list of what else to look forward to, in addition to future design bugs coming out of the foundation design, it is important to keep a list of these things by the side. That is exactly what this section is about.

## Project Structure

Structure is key and so currently, the project progresses in the following directory structure. Please note that only important files of this repo are highlighted.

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

## Diving Deeper

If you have made it this far, thank you so much for your interest in my small learning project! For a more detailed look into the insides, please look at the following documentations I have written. I will write down more stuff as the project expands and gets more complex with more design decisions involved.

- [System Architecture](docs/SYSTEM_ARCHITECTURE.md)
- [Functions API](docs/FUNCTIONS_API.md)


## A `¯\_(ツ)_/¯` Moment

If you have any feature suggestion, feel free to leave them as an issue. Maybe I'll implement some of the easier ones, who knows...

_If you like the progress and direction of the project so far, leaving a ⭐ would boost my morale a lot :)_

*P.S. Rust corrodes Ferrum lol.*