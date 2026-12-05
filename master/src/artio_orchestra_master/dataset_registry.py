import json
from datetime import datetime
from threading import RLock
from typing import List

import psycopg

from artio_orchestra_core import (
    Dataset,
    DatasetCriticality,
    DatasetLifecycleState,
    DatasetVersion,
    OcdsPublicationProfile,
)
from artio_orchestra_master.postgres import PostgresConnection
from artio_orchestra_master.postgres_migrations import migrate_postgres_component


class PostgresDatasetRegistry:
    def __init__(self, dsn: str) -> None:
        migrate_postgres_component(dsn, "dataset-registry")
        self._connection = PostgresConnection(dsn)
        self._lock = RLock()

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
                        ) VALUES (%s, %s, %s, %s, %s, %s, %s, %s, %s, %s, %s, %s, %s, %s, %s, %s, %s, %s)
                        """,
                        self._dataset_values(dataset),
                    )
            except psycopg.IntegrityError as error:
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
                SET name = %s, description = %s, owner_id = %s, steward_id = %s,
                    criticality = %s, lifecycle_state = %s, classification = %s,
                    domain_profile = %s, retention_days = %s, legal_hold = %s,
                    tags_json = %s, residency_regions_json = %s, updated_at = %s,
                    version = version + 1
                WHERE project_id = %s AND dataset_id = %s AND version = %s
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
                WHERE project_id = %s AND dataset_id = %s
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
                WHERE project_id = %s ORDER BY dataset_id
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
                        ) VALUES (%s, %s, %s, %s, %s, %s, %s, %s, %s, %s)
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
            except psycopg.IntegrityError as error:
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
                WHERE project_id = %s AND dataset_version_id = %s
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
                WHERE project_id = %s AND dataset_id = %s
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
                        ) VALUES (%s, %s, %s, %s, %s, %s, %s, %s, %s, %s, %s, %s, %s, %s, %s, %s, %s, %s, %s, %s, %s)
                        """,
                        self._ocds_values(profile),
                    )
            except psycopg.IntegrityError as error:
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
                SET ocds_version = %s, publisher_name = %s, publisher_uri = %s,
                    ocid_prefix = %s, publication_policy_uri = %s, license_id = %s,
                    base_language = %s, extension_urls_json = %s,
                    field_mapping_artifact_id = %s, codelist_mapping_artifact_id = %s,
                    release_packages = %s, record_packages = %s, api_access = %s,
                    bulk_download = %s, tabular_publication = %s, updated_at = %s,
                    version = version + 1
                WHERE project_id = %s AND dataset_id = %s AND version = %s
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
                WHERE project_id = %s AND dataset_id = %s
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
            source_window_start=PostgresDatasetRegistry._parse_optional_time(
                row["source_window_start"]
            ),
            source_window_end=PostgresDatasetRegistry._parse_optional_time(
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
