"""Responsible for data security and sincerity over the network"""
from __future__ import annotations

import base64

from cryptography.fernet import Fernet, InvalidToken
from cryptography.hazmat.primitives import hashes
from cryptography.hazmat.primitives.asymmetric.x25519 import (
    X25519PrivateKey,
    X25519PublicKey,
)
from cryptography.hazmat.primitives.kdf.hkdf import HKDF


class DataEncryption:
    """
    Response for encryption and decryption of data
    """
    def __init__(self, **kwargs) -> None:
        self.kwargs = kwargs

    def generate_keys(self) -> tuple[X25519PrivateKey, bytes]:
        """
        This generates private and public keys in bytes

        Returns:
            keys (tuple[X25519PrivateKey, bytes]): A tuple of private and public keys
        """
        pri_k = X25519PrivateKey.generate()
        pub_k = pri_k.public_key().public_bytes_raw()

        return (pri_k, pub_k)

    def fernet_comp(self, shared_sec: bytes) -> bytes:
        """
        This returns an encryption key that is compatible with Fernet.
        All encryption and decryption will use this key

        Args:
            shared_sec (bytes): The shared secret.

        Returns:
            bytes: encryption key.
        """
        kdf = HKDF(
            algorithm=hashes.SHA256(), length=32,
            salt=None, info=None
        ).derive(shared_sec)

        key = base64.urlsafe_b64encode(kdf)

        return key

    def compute_sec(self, pri_key: X25519PrivateKey, pub_key: bytes) -> bytes:
        """
        This performs a key exchange operation using the peer public key

        Args:
            pri_key (bytes): The private key
            pub_key (bytes): The peer public key gotten from over the network.

        Returns:
            bytes: Description.
        """
        shared_sec = pri_key.exchange(X25519PublicKey.from_public_bytes(pub_key))

        return shared_sec


    def encrypt(self, key: bytes | str, data: str | bytes) -> bytes:
        """
        Encrypts data using a key.

        Args:
            key (bytes | str): A key used in encrypting the data
            data (str | bytes): The data to be encrypted. Must be in string
                or byte form

        Returns:
            enc_data (bytes): The encrypted data
        """
        f = Fernet(key)

        if isinstance(data, str):
            data = data.encode()

        f_token = f.encrypt(data)

        return f_token

    def decrypt(self, key: str | bytes, data: bytes | str, ttl: int = 5) -> bytes:
        """
        Decrypts a data using a key

        Args:
            key (str | bytes): The key used in decrypting the data .
            data (bytes | str): The data to be decrypted known as the f_token.
            ttl (int): How long it takes for a token to be valid. Time starts
                counting from when it was encrypted.

        Returns:
            bytes: The decrypted data.
        """
        f = Fernet(key)

        try:
            dec_data = f.decrypt(token=data, ttl=ttl)
        except InvalidToken:
            # This is raised if the ttl is older or the token (data)
            # is malformed or not valid
            raise ValueError

        return dec_data
