"""Collect native ACL bindings without interpreting permissions."""

from .models import ACL


def collect_acls(client, timeout: float) -> list[ACL]:
    from confluent_kafka.admin import (
        AclBindingFilter,
        AclOperation,
        AclPermissionType,
        ResourcePatternType,
        ResourceType,
    )

    acl_filter = AclBindingFilter(
        ResourceType.ANY, None, ResourcePatternType.ANY, None, None,
        AclOperation.ANY, AclPermissionType.ANY,
    )
    future = client.describe_acls(acl_filter, request_timeout=timeout)
    bindings = future.result(timeout=timeout + 2)
    acls = [
        ACL(
            resource_type=binding.restype.name,
            resource_name=binding.name,
            resource_pattern_type=binding.resource_pattern_type.name,
            principal=binding.principal,
            host=binding.host,
            operation=binding.operation.name,
            permission_type=binding.permission_type.name,
        )
        for binding in bindings
    ]
    return sorted(
        acls,
        key=lambda acl: (
            acl.resource_type, acl.resource_name, acl.resource_pattern_type,
            acl.principal, acl.host, acl.operation, acl.permission_type,
        ),
    )
