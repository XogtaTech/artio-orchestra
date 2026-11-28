from uuid import NAMESPACE_URL, uuid5


def schedule_instance_id(dispatch_message_id: str) -> str:
    if not isinstance(dispatch_message_id, str) or not dispatch_message_id.strip():
        raise ValueError("dispatch_message_id must be a non-empty string")
    return str(uuid5(NAMESPACE_URL, "artio-orchestra-schedule-instance:" + dispatch_message_id))


def attempt_id(instance_id: str, attempt_number: int) -> str:
    if not isinstance(instance_id, str) or not instance_id.strip():
        raise ValueError("schedule_instance_id must be a non-empty string")
    if attempt_number < 0:
        raise ValueError("attempt_number cannot be negative")
    return str(uuid5(NAMESPACE_URL, "{}:attempt:{}".format(instance_id, attempt_number)))