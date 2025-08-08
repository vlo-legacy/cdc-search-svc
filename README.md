# Project README

This project uses `make` commands to run tests, start the API server, and manage Redis indexes for search functionality.

## Prerequisites

- [Go](https://golang.org/dl/) installed  
- `.envrc` file with necessary environment variables  
- [direnv](https://direnv.net/) installed (recommended for automatically loading `.envrc`)  
- A running Redis Stack instance with RediSearch enabled (required for `FT.CREATE` commands)  

Example `.envrc`:
```bash
# Redis connection details
export REDIS_ADDR="localhost:6379"
export REDIS_USERNAME=""
export REDIS_PASSWORD=""
export REDIS_DB=0
```

---

## Make Commands

### 1. Run Tests
```bash
make test
```
Runs all Go tests in the project with verbose output.

---

### 2. Run the API
```bash
make run
```
Starts the API server from `./cmd/api`.

---

### 3. Run Redis Migrations
```bash
make redis-migrate
```
Ensures required Redis indexes exist for the application.  
The command:
- Connects to Redis using `REDIS_ADDR` and related credentials.
- Verifies the connection with a `PING`.
- Creates the **`idx:identify`** RediSearch index if it does not already exist.

#### Redis Index Details

**Index name:** `idx:identify`  
**Type:** RediSearch JSON index (`ON JSON`)  
**Prefix:** `identify:` (only JSON keys with this prefix are indexed)  
**Schema:**
| JSON Path        | Alias       | Type  | Purpose                              |
|------------------|-------------|-------|--------------------------------------|
| `$.type`         | `type`      | TAG   | Entity type classification           |
| `$.name`         | `name`      | TEXT  | Full-text search on entity name      |
| `$.number`       | `number`    | TAG   | Exact matching on phone number       |
| `$.phone_type`   | `phone_type`| TAG   | Categorization of phone number type  |

This index enables:
- Full-text search on `name`
- Exact/tag-based filtering on `type`, `number`, and `phone_type`

Example CLI equivalent of the index creation:
```bash
FT.CREATE idx:identify ON JSON PREFIX 1 identify: SCHEMA \
  $.type AS type TAG \
  $.name AS name TEXT \
  $.number AS number TAG \
  $.phone_type AS phone_type TAG
```

---

## Notes
- `.envrc` is automatically included by the Makefile.
- Use `direnv allow` in the project directory to load environment variables.
- `redis-migrate` can be run safely multiple times — it will skip creating the index if it already exists.
- Requires **Redis Stack** (standard Redis won’t support `FT.CREATE`).

