"""qaechi-batch: run qaechi document extraction over a whole set of files.

The coordinator (`qaechi-batch serve`, extra `server`) reads a manifest, publishes one job per
document to the parser's Kafka topic within an in-flight window, follows the result events, retries
and times out jobs, and reports per run. The default install is the client and CLI that call it.
"""

__version__ = "0.6.1"  # x-release-please-version
