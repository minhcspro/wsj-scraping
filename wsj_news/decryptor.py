import base64
import json
import re
from cryptography.hazmat.primitives.ciphers import Cipher, algorithms, modes


def decrypt_and_decompress(encrypted_content: str, iv: str, document_key: str) -> str:
    decrypted_bytes = aes_ctr_decrypt(document_key, iv, encrypted_content)
    base64_str = buffer_to_string(decrypted_bytes, "base64")
    return decode_compressed_base64(base64_str)
