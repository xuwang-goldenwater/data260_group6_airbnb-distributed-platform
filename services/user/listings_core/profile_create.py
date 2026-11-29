"""Materialize a profile for an issuer-provisioned subject; never mint identities from body IDs."""
from pydantic import TypeAdapter, ValidationError

from .http import ApiError
from .models import ID
from .operations import run_operation
from .profile_store import profile_response
from .property_writes import dumps

SUBJECT = TypeAdapter(ID)


class ProfileCreation:
    def __init__(self, repository):
        self.repo = repository

    def create(self, kind, body, actor, key):
        if kind not in {"guest", "host"}:
            raise ValueError("Unknown profile kind")
        if actor.role != kind:
            raise ApiError(403, "PROFILE_ROLE_REQUIRED", "The token must have the matching profile role.")
        try:
            profile_id = SUBJECT.validate_python(actor.sub)
        except ValidationError:
            raise ApiError(400, "VALIDATION_ERROR", "The issuer must provision a valid profile ID as the token subject.") from None
        payload = body.model_dump(mode="json")
        table, identifier = kind + "s", kind + "_id"
        def action(cursor, now, operation_key):
            # Include soft-deleted rows: creation must not resurrect an old ID.
            cursor.execute(f"SELECT {identifier} FROM {table} WHERE {identifier}=%s FOR UPDATE", (profile_id,))
            if cursor.fetchone() is not None:
                raise ApiError(409, "PROFILE_ALREADY_EXISTS", "This identity already has a profile.")
            values = dict(payload)
            values.update({identifier: profile_id, "updated_datetime": now})
            if kind == "guest":
                values.update(saved_properties_count=0, booking_count=0, profile_created_datetime=now, deleted_datetime=None)
                if values["preferences"] is not None:
                    values["preferences"] = dumps(values["preferences"])
            else:
                values.update(verification_status="pending", response_rate=0, response_time=None,
                              host_since=now.date().isoformat(), access_level="host")
            columns = list(values)
            cursor.execute("INSERT INTO " + table + " (" + ",".join("`" + c + "`" for c in columns)
                           + ") VALUES (" + ",".join(["%s"] * len(columns)) + ")", [values[c] for c in columns])
            cursor.execute(f"SELECT * FROM {table} WHERE {identifier}=%s", (profile_id,))
            return profile_response(cursor.fetchone())
        try:
            return run_operation(self.repo, "user_http_operations", actor, "/" + table + "/create", key, payload, action)
        except ApiError as error:
            if getattr(error, "mysql_code", None) != 1062:
                raise
            # The failed transaction is rolled back before this classification.
            # Distinguish a concurrently claimed subject from an email collision.
            with self.repo.connection() as conn, conn.cursor() as cursor:
                cursor.execute(f"SELECT {identifier} FROM {table} WHERE {identifier}=%s", (profile_id,))
                if cursor.fetchone() is not None:
                    raise ApiError(409, "PROFILE_ALREADY_EXISTS", "This identity already has a profile.") from None
            raise ApiError(409, "EMAIL_ALREADY_EXISTS", "That email is already in use.") from None
