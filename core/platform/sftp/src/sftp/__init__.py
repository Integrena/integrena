"""Platform SFTP capability: atomic outbound uploader with CWE-22 containment."""

from sftp.client import SftpDeliveryPolicy, SftpOutboundClient
from sftp.ports import (
    SftpTransferError,
    SftpTransferPort,
    SftpUploadReceipt,
)

__all__ = [
    "SftpDeliveryPolicy",
    "SftpOutboundClient",
    "SftpTransferError",
    "SftpTransferPort",
    "SftpUploadReceipt",
]
