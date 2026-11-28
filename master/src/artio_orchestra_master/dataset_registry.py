import json
import sqlite3
from datetime import datetime
from pathlib import Path
from threading import RLock
from typing import List, Union

from artio_orchestra_core import (
    Dataset,
    DatasetCriticality,
    DatasetLifecycleState,
    DatasetVersion,
    OcdsPublicationProfile,
)
from artio_orchestra_master.database import SQLiteMigration, configure_sqlite, migrate_sqlite, require_columns


class SQLiteDatasetRegistry:
    def __init__(self, database: Union[str, Path] = ":memory:") -> None:
        self._connection = sqlite3.connect(str(database), check_same_thread=False)
        self._connection.row_factory = sqlite3.Row
        configure_sqlite(self._connection)
        self._lock = RLock()
        with self._connection:
            for statement in DATASET_SCHEMA:
                self._connection.execute(statement)
        migrate_sqlite(
            self._connection,
            "dataset-registry",
            (SQLiteMigration(1, require_columns({
                "governed_datasets": (
                    "project_id", "dataset_id", "tenant_id", "owner_id",
                    "steward_id", "lifecycle_state", "version",
                ),
                "governed_dataset_versions": (
                    "project_id", "dataset_version_id", "dataset_id",
                    "producer_run_id", "schema_fingerprint",
                ),
                "governed_ocds_profiles": (
                    "project_id", "dataset_id", "ocds_version", "ocid_prefix",
                    "field_mapping_artifact_id", "version",
                ),
            })),),
        )

    def register(self, dataset: Dataset) -> Dataset:
        with self._lock:
            try:
                with self._connection:
                    self._connection.execute(
                        """
                        INSERT INTO governed_datasets (
                            project_id, dataset_id, tenant_id, name, description,
                            owner_id, steward_id, criticality, lifecycle_state,
                            classification, domain_profile, retention_days, legal_hold,
                            tags_json, residency_regions_json, created_at, updated_at, version
                        ) VALUES (?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?)
                        """,
                        self._dataset_values(dataset),
                    )
            except sqlite3.IntegrityError as error:
                try:
                    existing = self.get(dataset.project_id, dataset.dataset_id)
                except KeyError:
                    raise ValueError("dataset registration violates governance constraints") from error
                if existing == dataset:
                    return existing
                raise ValueError("dataset {} already exists".format(dataset.dataset_id)) from error
        return dataset

    def update(self, dataset: Dataset, expected_version: int) -> Dataset:
        with self._lock, self._connection:
            current = self.get(dataset.project_id, dataset.dataset_id)
            if current.tenant_id != dataset.tenant_id:
                raise ValueError("dataset tenant cannot change")
            if current.created_at != dataset.created_at:
                raise ValueError("dataset creation time cannot change")
            cursor = self._connection.execute(
                """
                UPDATE governed_datasets
                SET name = ?, description = ?, owner_id = ?, steward_id = ?,
                    criticality = ?, lifecycle_state = ?, classification = ?,
                    domain_profile = ?, retention_days = ?, legal_hold = ?,
                    tags_json = ?, residency_regions_json = ?, updated_at = ?,
                    version = version + 1
                WHERE project_id = ? AND dataset_id = ? AND version = ?
                """,
                (
                    dataset.name,
                    dataset.description,
                    dataset.owner_id,
                    dataset.steward_id,
                    dataset.criticality.value,
                    dataset.lifecycle_state.value,
                    dataset.classification,
                    dataset.domain_profile,
                    dataset.retention_days,
                    int(dataset.legal_hold),
                    json.dumps(list(dataset.tags), sort_keys=True),
                    json.dumps(list(dataset.allowed_residency_regions), sort_keys=True),
                    dataset.updated_at.isoformat(),
                    dataset.project_id,
                    dataset.dataset_id,
                    expected_version,
                ),
            )
            if cursor.rowcount != 1:
                raise ValueError("dataset version conflict")
        return self.get(dataset.project_id, dataset.dataset_id)

    def get(self, project_id: str, dataset_id: str) -> Dataset:
        with self._lock:
            row = self._connection.execute(
                """
                SELECT * FROM governed_datasets
                WHERE project_id = ? AND dataset_id = ?
                """,
                (project_id, dataset_id),
            ).fetchone()
        if row is None:
            raise KeyError("unknown dataset: {}/{}".format(project_id, dataset_id))
        return self._dataset_from_row(row)

    def list_for_project(self, project_id: str) -> List[Dataset]:
        with self._lock:
            rows = self._connection.execute(
                """
                SELECT * FROM governed_datasets
                WHERE project_id = ? ORDER BY dataset_id
                """,
                (project_id,),
            ).fetchall()
        return [self._dataset_from_row(row) for row in rows]

    def record_version(self, version: DatasetVersion) -> DatasetVersion:
        dataset = self.get(version.project_id, version.dataset_id)
        if dataset.tenant_id != version.tenant_id:
            raise ValueError("dataset version tenant does not match dataset")
        with self._lock:
            try:
                with self._connection:
                    self._connection.execute(
                        """
                        INSERT INTO governed_dataset_versions (
                            project_id, dataset_version_id, dataset_id, tenant_id,
                            producer_run_id, schema_fingerprint, definition_version,
                            source_window_start, source_window_end, created_at
                        ) VALUES (?, ?, ?, ?, ?, ?, ?, ?, ?, ?)
                        """,
                        (
                            version.project_id,
                            version.dataset_version_id,
                            version.dataset_id,
                            version.tenant_id,
                            version.producer_run_id,
                            version.schema_fingerprint,
                            version.definition_version,
                            self._optional_time(version.source_window_start),
                            self._optional_time(version.source_window_end),
                            version.created_at.isoformat(),
                        ),
                    )
            except sqlite3.IntegrityError as error:
                try:
                    existing = self.get_version(version.project_id, version.dataset_version_id)
                except KeyError:
                    raise ValueError("dataset version violates governance constraints") from error
                if existing == version:
                    return existing
                raise ValueError(
                    "dataset version {} already exists".format(version.dataset_version_id)
                ) from error
        return version

    def get_version(self, project_id: str, dataset_version_id: str) -> DatasetVersion:
        with self._lock:
            row = self._connection.execute(
                """
                SELECT * FROM governed_dataset_versions
                WHERE project_id = ? AND dataset_version_id = ?
                """,
                (project_id, dataset_version_id),
            ).fetchone()
        if row is None:
            raise KeyError(
                "unknown dataset version: {}/{}".format(project_id, dataset_version_id)
            )
        return self._version_from_row(row)

    def list_versions(self, project_id: str, dataset_id: str) -> List[DatasetVersion]:
        self.get(project_id, dataset_id)
        with self._lock:
            rows = self._connection.execute(
                """
                SELECT * FROM governed_dataset_versions
                WHERE project_id = ? AND dataset_id = ?
                ORDER BY created_at DESC, dataset_version_id DESC
                """,
                (project_id, dataset_id),
            ).fetchall()
        return [self._version_from_row(row) for row in rows]

    def register_ocds_profile(self, profile: OcdsPublicationProfile) -> OcdsPublicationProfile:
        dataset = self.get(profile.project_id, profile.dataset_id)
        if dataset.tenant_id != profile.tenant_id:
            raise ValueError("OCDS profile tenant does not match dataset")
        if (dataset.domain_profile or "").lower() != "ocds":
            raise ValueError("dataset must declare the ocds domain profile")
        with self._lock:
            try:
                with self._connection:
                    self._connection.execute(
                        """
                        INSERT INTO governed_ocds_profiles (
                            project_id, dataset_id, tenant_id, ocds_version,
                            publisher_name, publisher_uri, ocid_prefix,
                            publication_policy_uri, license_id, base_language,
                            extension_urls_json, field_mapping_artifact_id,
                            codelist_mapping_artifact_id, release_packages,
                            record_packages, api_access, bulk_download,
                            tabular_publication, created_at, updated_at, version
                        ) VALUES (?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?)
                        """,
                        self._ocds_values(profile),
                    )
            except sqlite3.IntegrityError as error:
                try:
                    existing = self.get_ocds_profile(profile.project_id, profile.dataset_id)
                except KeyError:
                    raise ValueError("OCDS profile violates governance constraints") from error
                if existing == profile:
                    return existing
                raise ValueError("OCDS profile already exists for dataset {}".format(profile.dataset_id)) from error
        return profile

    def update_ocds_profile(
        self,
        profile: OcdsPublicationProfile,
        expected_version: int,
    ) -> OcdsPublicationProfile:
        current = self.get_ocds_profile(profile.project_id, profile.dataset_id)
        if current.tenant_id != profile.tenant_id:
            raise ValueError("OCDS profile tenant cannot change")
        if current.created_at != profile.created_at:
            raise ValueError("OCDS profile creation time cannot change")
        with self._lock, self._connection:
            cursor = self._connection.execute(
                """
                UPDATE governed_ocds_profiles
                SET ocds_version = ?, publisher_name = ?, publisher_uri = ?,
                    ocid_prefix = ?, publication_policy_uri = ?, license_id = ?,
                    base_language = ?, extension_urls_json = ?,
                    field_mapping_artifact_id = ?, codelist_mapping_artifact_id = ?,
                    release_packages = ?, record_packages = ?, api_access = ?,
                    bulk_download = ?, tabular_publication = ?, updated_at = ?,
                    version = version + 1
                WHERE project_id = ? AND dataset_id = ? AND version = ?
                """,
                (
                    profile.ocds_version,
                    profile.publisher_name,
                    profile.publisher_uri,
                    profile.ocid_prefix,
                    profile.publication_policy_uri,
                    profile.license_id,
                    profile.base_language,
                    json.dumps(list(profile.extension_urls), sort_keys=True),
                    profile.field_mapping_artifact_id,
                    profile.codelist_mapping_artifact_id,
                    int(profile.release_packages),
                    int(profile.record_packages),
                    int(profile.api_access),
                    int(profile.bulk_download),
                    int(profile.tabular_publication),
                    profile.updated_at.isoformat(),
                    profile.project_id,
                    profile.dataset_id,
                    expected_version,
                ),
            )
            if cursor.rowcount != 1:
                raise ValueError("OCDS profile version conflict")
        return self.get_ocds_profile(profile.project_id, profile.dataset_id)

    def get_ocds_profile(self, project_id: str, dataset_id: str) -> OcdsPublicationProfile:
        with self._lock:
            row = self._connection.execute(
                """
                SELECT * FROM governed_ocds_profiles
                WHERE project_id = ? AND dataset_id = ?
                """,
                (project_id, dataset_id),
            ).fetchone()
        if row is None:
            raise KeyError("unknown OCDS profile: {}/{}".format(project_id, dataset_id))
        return self._ocds_from_row(row)

    def close(self) -> None:
        with self._lock:
            self._connection.close()

    @staticmethod
    def _dataset_values(dataset: Dataset):
        return (
            dataset.project_id,
            dataset.dataset_id,
            dataset.tenant_id,
            dataset.name,
            dataset.description,
            dataset.owner_id,
            dataset.steward_id,
            dataset.criticality.value,
            dataset.lifecycle_state.value,
            dataset.classification,
            dataset.domain_profile,
            dataset.retention_days,
            int(dataset.legal_hold),
            json.dumps(list(dataset.tags), sort_keys=True),
            json.dumps(list(dataset.allowed_residency_regions), sort_keys=True),
            dataset.created_at.isoformat(),
            dataset.updated_at.isoformat(),
            dataset.version,
        )

    @staticmethod
    def _dataset_from_row(row) -> Dataset:
        return Dataset(
            dataset_id=row["dataset_id"],
            tenant_id=row["tenant_id"],
            project_id=row["project_id"],
            name=row["name"],
            description=row["description"],
            owner_id=row["owner_id"],
            steward_id=row["steward_id"],
            criticality=DatasetCriticality(row["criticality"]),
            lifecycle_state=DatasetLifecycleState(row["lifecycle_state"]),
            classification=row["classification"],
            domain_profile=row["domain_profile"],
            retention_days=row["retention_days"],
            legal_hold=bool(row["legal_hold"]),
            tags=json.loads(row["tags_json"]),
            allowed_residency_regions=json.loads(row["residency_regions_json"]),
            created_at=datetime.fromisoformat(row["created_at"]),
            updated_at=datetime.fromisoformat(row["updated_at"]),
            version=row["version"],
        )

    @staticmethod
    def _version_from_row(row) -> DatasetVersion:
        return DatasetVersion(
            dataset_version_id=row["dataset_version_id"],
            dataset_id=row["dataset_id"],
            tenant_id=row["tenant_id"],
            project_id=row["project_id"],
            producer_run_id=row["producer_run_id"],
            schema_fingerprint=row["schema_fingerprint"],
            definition_version=row["definition_version"],
            source_window_start=SQLiteDatasetRegistry._parse_optional_time(
                row["source_window_start"]
            ),
            source_window_end=SQLiteDatasetRegistry._parse_optional_time(
                row["source_window_end"]
            ),
            created_at=datetime.fromisoformat(row["created_at"]),
        )

    @staticmethod
    def _ocds_values(profile: OcdsPublicationProfile):
        return (
            profile.project_id,
            profile.dataset_id,
            profile.tenant_id,
            profile.ocds_version,
            profile.publisher_name,
            profile.publisher_uri,
            profile.ocid_prefix,
            profile.publication_policy_uri,
            profile.license_id,
            profile.base_language,
            json.dumps(list(profile.extension_urls), sort_keys=True),
            profile.field_mapping_artifact_id,
            profile.codelist_mapping_artifact_id,
            int(profile.release_packages),
            int(profile.record_packages),
            int(profile.api_access),
            int(profile.bulk_download),
            int(profile.tabular_publication),
            profile.created_at.isoformat(),
            profile.updated_at.isoformat(),
            profile.version,
        )

    @staticmethod
    def _ocds_from_row(row) -> OcdsPublicationProfile:
        return OcdsPublicationProfile(
            dataset_id=row["dataset_id"],
            tenant_id=row["tenant_id"],
            project_id=row["project_id"],
            ocds_version=row["ocds_version"],
            publisher_name=row["publisher_name"],
            publisher_uri=row["publisher_uri"],
            ocid_prefix=row["ocid_prefix"],
            publication_policy_uri=row["publication_policy_uri"],
            license_id=row["license_id"],
            base_language=row["base_language"],
            extension_urls=json.loads(row["extension_urls_json"]),
            field_mapping_artifact_id=row["field_mapping_artifact_id"],
            codelist_mapping_artifact_id=row["codelist_mapping_artifact_id"],
            release_packages=bool(row["release_packages"]),
            record_packages=bool(row["record_packages"]),
            api_access=bool(row["api_access"]),
            bulk_download=bool(row["bulk_download"]),
            tabular_publication=bool(row["tabular_publication"]),
            created_at=datetime.fromisoformat(row["created_at"]),
            updated_at=datetime.fromisoformat(row["updated_at"]),
            version=row["version"],
        )

    @staticmethod
    def _optional_time(value):
        return value.isoformat() if value is not None else None

    @staticmethod
    def _parse_optional_time(value):
        return datetime.fromisoformat(value) if value is not None else None


DATASET_SCHEMA = (
    """
    CREATE TABLE IF NOT EXISTS governed_datasets (
        project_id TEXT NOT NULL,
        dataset_id TEXT NOT NULL,
        tenant_id TEXT NOT NULL,
        name TEXT NOT NULL,
        description TEXT NOT NULL,
        owner_id TEXT NOT NULL,
        steward_id TEXT NOT NULL,
        criticality TEXT NOT NULL CHECK (criticality IN ('LOW', 'MEDIUM', 'HIGH', 'CRITICAL')),
        lifecycle_state TEXT NOT NULL CHECK (lifecycle_state IN ('DRAFT', 'ACTIVE', 'DEPRECATED', 'RETIRED')),
        classification TEXT NOT NULL,
        domain_profile TEXT,
        retention_days INTEGER CHECK (retention_days IS NULL OR retention_days > 0),
        legal_hold INTEGER NOT NULL CHECK (legal_hold IN (0, 1)),
        tags_json TEXT NOT NULL,
        residency_regions_json TEXT NOT NULL,
        created_at TEXT NOT NULL,
        updated_at TEXT NOT NULL,
        version INTEGER NOT NULL CHECK (version >= 1),
        PRIMARY KEY (project_id, dataset_id)
    )
    """,
    """
    CREATE TABLE IF NOT EXISTS governed_dataset_versions (
        project_id TEXT NOT NULL,
        dataset_version_id TEXT NOT NULL,
        dataset_id TEXT NOT NULL,
        tenant_id TEXT NOT NULL,
        producer_run_id TEXT NOT NULL,
        schema_fingerprint TEXT NOT NULL,
        definition_version TEXT NOT NULL,
        source_window_start TEXT,
        source_window_end TEXT,
        created_at TEXT NOT NULL,
        PRIMARY KEY (project_id, dataset_version_id),
        FOREIGN KEY (project_id, dataset_id)
            REFERENCES governed_datasets(project_id, dataset_id)
    )
    """,
    """
    CREATE TABLE IF NOT EXISTS governed_ocds_profiles (
        project_id TEXT NOT NULL,
        dataset_id TEXT NOT NULL,
        tenant_id TEXT NOT NULL,
        ocds_version TEXT NOT NULL,
        publisher_name TEXT NOT NULL,
        publisher_uri TEXT NOT NULL,
        ocid_prefix TEXT NOT NULL,
        publication_policy_uri TEXT NOT NULL,
        license_id TEXT NOT NULL,
        base_language TEXT NOT NULL,
        extension_urls_json TEXT NOT NULL,
        field_mapping_artifact_id TEXT NOT NULL,
        codelist_mapping_artifact_id TEXT NOT NULL,
        release_packages INTEGER NOT NULL CHECK (release_packages IN (0, 1)),
        record_packages INTEGER NOT NULL CHECK (record_packages IN (0, 1)),
        api_access INTEGER NOT NULL CHECK (api_access IN (0, 1)),
        bulk_download INTEGER NOT NULL CHECK (bulk_download IN (0, 1)),
        tabular_publication INTEGER NOT NULL CHECK (tabular_publication IN (0, 1)),
        created_at TEXT NOT NULL,
        updated_at TEXT NOT NULL,
        version INTEGER NOT NULL CHECK (version >= 1),
        PRIMARY KEY (project_id, dataset_id),
        FOREIGN KEY (project_id, dataset_id)
            REFERENCES governed_datasets(project_id, dataset_id)
    )
    """,
    "CREATE INDEX IF NOT EXISTS idx_governed_datasets_tenant ON governed_datasets (tenant_id, project_id)",
    "CREATE INDEX IF NOT EXISTS idx_governed_dataset_versions_dataset ON governed_dataset_versions (project_id, dataset_id, created_at DESC)",
)