# API Reference

::: open_postgres_checkpointer

::: open_postgres_checkpointer.ext

::: open_postgres_checkpointer.rehydrate
    options:
      members:
        - rehydrate
        - rehydrate_sync
        - RehydrateReport
        - DEFAULT_BATCH_BYTES

::: open_postgres_checkpointer.calibrate
    options:
      members:
        - calibrate
        - calibrate_sync
        - CalibrationReport
        - CorpusStats
        - ChannelBytes
        - StorageEstimate
        - DEFAULT_MAX_THREADS
        - DEFAULT_MAX_BYTES
        - DEFAULT_ACTIVE_THREADS

::: open_postgres_checkpointer.compact
    options:
      members:
        - compact
        - compact_sync
        - CompactReport
        - DEFAULT_BATCH_BYTES
