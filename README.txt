kv-store
A simple key-value store I built in Rust to understand how databases like Redis actually work under the hood.
Started this after reading about how Bitcask works. Basically, instead of updating values in place, you just keep appending to a log file and maintain an index in memory. Surprisingly simple concept, but it works really well.
Features

GET, SET, DELETE over TCP
Data persists to disk via append only log
Multiple clients are handled concurrently using Tokio
Background compaction to stop the log file from growing forever

How to run
cargo run
Then connect with netcat:
nc 127.0.0.1 7878
SET name Rishi
GET name
DELETE name
What I learned

Rust ownership is brutal at first but once it clicks its actually really helpful for catching bugs
Append-only logs are a really elegant solution to the crash recovery problem
Tokio makes async pretty approachable once you get used to the syntax
The compaction part was the trickiest because you have to be careful about concurrent reads happening while you rewrite the file

Known issues/things I want to improve

compaction just runs every 30 seconds, should probably trigger based on file size instead
no support for range queries
the protocol is very basic, no binary encoding or anything
havent properly tested what happens if the process crashes mid write
