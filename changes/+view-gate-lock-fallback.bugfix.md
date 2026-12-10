A view build no longer fails when the skip pre-check loses a lock: if SQL Server picks the catalog read as a deadlock victim or it hits the session's `LOCK_TIMEOUT`, the view rebuilds instead.
