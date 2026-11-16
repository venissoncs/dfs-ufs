import hashlib
import os
from cryptography.hazmat.primitives.ciphers.aead import AESGCM


def compute_sha256(data: bytes) -> str:
    """RF4 - Calcula o hash SHA-256 em hexadecimal."""
    return hashlib.sha256(data).hexdigest()


def encrypt_aes_gcm(plaintext: bytes, key_hex: str) -> bytes:
    """
    RF9 - Criptografa dados com AES-256-GCM.
    Retorna: nonce (12 bytes) + ciphertext + tag (16 bytes).
    O hash do bloco é calculado sobre o retorno desta função para permitir
    verificação nos Storage Nodes sem expor a chave secreta.
    """
    key = bytes.fromhex(key_hex)
    nonce = os.urandom(12)
    aesgcm = AESGCM(key)
    ciphertext = aesgcm.encrypt(nonce, plaintext, None)
    return nonce + ciphertext


def decrypt_aes_gcm(payload: bytes, key_hex: str) -> bytes:
    """RF9 - Descriptografa payload gerado por encrypt_aes_gcm."""
    if len(payload) < 28:
        raise ValueError("Payload cifrado inválido ou truncado.")
    key = bytes.fromhex(key_hex)
    nonce = payload[:12]
    ciphertext = payload[12:]
    aesgcm = AESGCM(key)
    return aesgcm.decrypt(nonce, ciphertext, None)
