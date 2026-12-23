# Third-party notices

This project includes code from the following projects.

## langgraph-checkpoint-postgres

- Source: <https://github.com/langchain-ai/langgraph/tree/main/libs/checkpoint-postgres>
- Version: 3.2.0
- What is included: the schema migration statements in
  `src/open_postgres_checkpointer/_migrations.py` (`MIGRATIONS`), copied from
  `langgraph/checkpoint/postgres/base.py`, so this saver creates the same tables upstream does.
- License: MIT, below

## langgraph-checkpoint-conformance

- Source: <https://github.com/langchain-ai/langgraph/tree/main/libs/checkpoint-conformance>
- Version: 0.0.3
- What is included: `tests/fixtures/transcript_cases.json`, a copy of
  `langgraph/checkpoint/conformance/spec/transcript_cases.json`. It is used by the tests only.
- License: MIT, below

```text
MIT License

Copyright (c) 2024 LangChain, Inc.

Permission is hereby granted, free of charge, to any person obtaining a copy
of this software and associated documentation files (the "Software"), to deal
in the Software without restriction, including without limitation the rights
to use, copy, modify, merge, publish, distribute, sublicense, and/or sell
copies of the Software, and to permit persons to whom the Software is
furnished to do so, subject to the following conditions:

The above copyright notice and this permission notice shall be included in all
copies or substantial portions of the Software.

THE SOFTWARE IS PROVIDED "AS IS", WITHOUT WARRANTY OF ANY KIND, EXPRESS OR
IMPLIED, INCLUDING BUT NOT LIMITED TO THE WARRANTIES OF MERCHANTABILITY,
FITNESS FOR A PARTICULAR PURPOSE AND NONINFRINGEMENT. IN NO EVENT SHALL THE
AUTHORS OR COPYRIGHT HOLDERS BE LIABLE FOR ANY CLAIM, DAMAGES OR OTHER
LIABILITY, WHETHER IN AN ACTION OF CONTRACT, TORT OR OTHERWISE, ARISING FROM,
OUT OF OR IN CONNECTION WITH THE SOFTWARE OR THE USE OR OTHER DEALINGS IN THE
SOFTWARE.
```
