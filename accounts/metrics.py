from telemetry import counter, gauge, histogram

AUTH = counter("auth_outcomes", "Account operations", "outcome")
DENIED = counter("access_denied", "Denied operations", "reason")
SESSIONS = counter("session_activity", "Server session lifecycle", "event")
ALERT_TIME = histogram("alert_evaluation_seconds", "Business alert evaluation time")
ALERTS = counter("alert_evaluations", "Business evaluations", "outcome")
OCCURRENCES = counter("alert_occurrences", "Committed alert events")
NOTICES = counter("notifications", "In-app notifications created", "kind")
JOBS = counter("scheduled_reports", "Durable execution transitions", "outcome")
BACKLOG = gauge("scheduler_backlog", "Schedules due and queued jobs")
HISTORY = counter("history_failures", "Report persistence failures")
