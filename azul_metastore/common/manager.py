"""Defines the manager class."""

from azul_security import security as azsec

from azul_metastore import settings
from azul_metastore.common import search_data
from azul_metastore.encoders import annotation, binary2, cache, plugin, status


class Manager:
    """Surround several Wrapper objects to expose access based on document type."""

    def __init__(self):
        """Manage multiple wrapper instances to allow interaction with documents stored in opensearch."""
        self.s = settings.get()

        self.azsec = azsec.Security()

        self.binary2 = binary2.Binary2(setting_overrides=self.s.binary2_index_config.model_dump())
        self.status = status.Status(setting_overrides=self.s.status_index_config.model_dump())
        self.plugin = plugin.Plugin(setting_overrides=self.s.plugin_index_config.model_dump())

        self.annotation = annotation.Annotation()
        self.cache = cache.Cache()

    def initialise(self, sd: search_data.SearchData, *, force: bool = False):
        """Make sure all indices and templates exist."""
        # create base indices first
        # Shard and replica counts for the OpenSearch indexes created by metastore.
        # Binary2 documents are stored in a shared index, so shard
        # and replica counts for that index are configured here rather than in
        # individual plugin configurations.
        #
        # To override these values, set:
        #   metastore.status_index
        #   metastore.plugin_index
        #   metastore.binary_index
        #
        # Changes require reindexing or waiting for old indices to age out.
        self.binary2.w.initialise(sd, force=force)
        self.status.w.initialise(sd, force=force)
        self.plugin.w.initialise(sd, force=force)
        self.annotation.w.initialise(sd, force=force)
        self.cache.w.initialise(sd, force=force)

    def check_canary(self, sd: search_data.SearchData):
        """Write a canary file to opensearch, to check that indices are available.

        Reuse the cache index, since there is no need for a separate index.
        """
        tag = {
            "type": "canary",
            "timestamp": "1993-12-10T00:00:01Z",
            "unique": "doom",
            "user_security": "guy",
            "count": "1",
        }
        self.cache.w.wrap_and_index_docs(sd, [self.cache.encode(tag)])

    def get_source_aliases(self, source: str) -> list[str]:
        """Return the source alias which can be used to query only documents for a specific source."""
        return [
            self.binary2.w.get_subalias(source),
        ]
