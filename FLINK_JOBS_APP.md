# Flink jobs

A page in the left sidebar of Hue that lists the jobs of the Flink cluster and lets you stop them. It's available at
`/hue/flinkjobs/`.

## What it does

- Lists all the jobs known to the cluster with their name, ID, status and start time (in the time zone of the browser).
- Shows active jobs first, then failed, canceled and finished ones. Within each of these groups the newest job is first.
  Click a column header to sort by name, status or start time.
- Filters the list by name or ID and by status.
- Links every job to the Flink Dashboard.
- Stops an active job after a confirmation. The job is canceled **without a savepoint**.
- Loads the list when the page is opened, after a job is stopped and when you click **Refresh**. Auto-refresh is off by
  default and can be set to 3, 5, 10 or 30 seconds. It pauses while another Hue app is open.

## Configuration

The page uses the existing Flink interpreter, so there is nothing new to configure:

```ini
[notebook]
[[interpreters]]
[[[flink]]]
name=Flink
interface=flink
options='{"url": "http://localhost:8083", "session_cluster_url": "http://localhost:8081"}'
```

| Option                | Used for                                                                                   |
| --------------------- | ------------------------------------------------------------------------------------------ |
| `url`                 | SQL Gateway, the only Flink service Hue talks to                                           |
| `session_cluster_url` | links to the Flink Dashboard, opened by the browser. Without it the links aren't displayed |

The sidebar entry is only displayed when a Flink interpreter is configured and the user has access to the app. If there
are several Flink interpreters, the first one is used.

To turn the page off, add `flinkjobs` to `app_blacklist` in the `[desktop]` section.

### Access

Everyone with the `flinkjobs.access` permission can see **and stop** all the jobs, including those started by others,
because `SHOW JOBS` doesn't return the owner of a job. Hue logs who stopped which job.

`hue migrate` creates the permission and grants it to the default group. Other groups get it in **Administer Users** >
**Groups**. Removing the permission doesn't prevent running `STOP JOB` in the editor.

## Installation

The app has to be registered once in an existing environment. A new build, including the Docker image, does it
automatically.

```bash
make apps          # registers the app and runs the migrations
npm run webpack    # builds the frontend
```

Restart Hue afterwards.

## How it works

```
FlinkJobsPage (React)  ->  /flinkjobs/api/jobs       ->  SHOW JOBS        ->  SQL Gateway
                       ->  /flinkjobs/api/jobs/stop  ->  STOP JOB '<id>'  ->  SQL Gateway
```

| Endpoint                        | Parameters      | Response                                                                        |
| ------------------------------- | --------------- | ------------------------------------------------------------------------------- |
| `GET /flinkjobs/api/jobs`       |                 | `{"jobs": [{"id", "name", "status", "start_time", "active", "dashboard_url"}]}` |
| `POST /flinkjobs/api/jobs/stop` | `job_id` (form) | `{"job_id"}`                                                                    |

Errors are returned as `{"message"}` with the HTTP status 400, 404 or 500. The message is the root cause from the Flink
stack trace.

Design decisions:

- **Every request opens its own SQL Gateway session and closes it.** The session of the editor isn't used, so its catalog
  and settings don't matter and nothing has to be stored.
- **The session uses UTC.** Flink formats the start time in the time zone of the session, but always marks it as UTC.
- **Unknown statuses are treated as active.** Only `FINISHED`, `CANCELED` and `FAILED` are final.
- **The job ID is validated** (32 hexadecimal characters) before it becomes a part of the statement.

### Code

| Path                                         | Content                                                       |
| -------------------------------------------- | ------------------------------------------------------------- |
| `apps/flinkjobs/src/flinkjobs/client.py`     | communication with the SQL Gateway                            |
| `apps/flinkjobs/src/flinkjobs/api.py`        | endpoints, validation and error handling                      |
| `desktop/core/src/desktop/js/apps/flinkJobs` | the page, the stop dialog, sorting and filtering (`utils.ts`) |

The rest of Hue only contains the integration points:

- `desktop/core/src/desktop/models.py`: the sidebar entry
- `desktop/core/src/desktop/js/components/sidebar/HueSidebar.vue`: its icon and highlighting
- `desktop/core/src/desktop/js/onePageViewModel.js`: the route

The app reuses `FlinkSqlClient` from `notebook/connectors/flink_sql.py`.

## Limitations

- Flink only keeps completed jobs for a limited time (`jobstore.expiration-time`, one hour by default), later they
  disappear from the list.
- The list only contains the jobs of the cluster the SQL Gateway is connected to.
- Stopping with a savepoint isn't supported. Run `STOP JOB '<id>' WITH SAVEPOINT` in the editor instead.
- `SHOW JOBS` and `STOP JOB` have to be supported by the Flink version. Tested with Flink 2.0.

## Tests

```bash
build/env/bin/pytest apps/flinkjobs
npx jest desktop/core/src/desktop/js/apps/flinkJobs
```
