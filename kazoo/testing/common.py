#
#  Copyright (C) 2010-2011, 2011 Canonical Ltd. All Rights Reserved
#
#  This file was originally taken from txzookeeper and modified later.
#
#  Authors:
#   Kapil Thangavelu and the Kazoo team
#
#  txzookeeper is free software: you can redistribute it and/or modify
#  it under the terms of the GNU Lesser General Public License as published by
#  the Free Software Foundation, either version 3 of the License, or
#  (at your option) any later version.
#
#  txzookeeper is distributed in the hope that it will be useful,
#  but WITHOUT ANY WARRANTY; without even the implied warranty of
#  MERCHANTABILITY or FITNESS FOR A PARTICULAR PURPOSE.  See the
#  GNU Lesser General Public License for more details.
#
#  You should have received a copy of the GNU Lesser General Public License
#  along with txzookeeper.  If not, see <http://www.gnu.org/licenses/>.
from __future__ import annotations

import code
import datetime
import logging
import os
import os.path
import pathlib
import shutil
import signal
import subprocess
import tempfile
import traceback
from collections import namedtuple
from glob import glob
from itertools import chain
from typing import TYPE_CHECKING, Any, TypedDict

import jks
from cryptography import x509
from cryptography.hazmat.primitives import asymmetric, hashes, serialization
from cryptography.x509.oid import NameOID

if TYPE_CHECKING:
    from collections.abc import Iterator
    from types import FrameType

log = logging.getLogger(__name__)


def debug(sig: int, frame: FrameType | None) -> None:
    """Interrupt running process, and provide a python prompt for
    interactive debugging."""
    d = {"_frame": frame}  # Allow access to frame object.
    if frame is not None:
        d.update(frame.f_globals)  # Unless shadowed by global
        d.update(frame.f_locals)

    i = code.InteractiveConsole(d)
    message = "Signal received : entering python shell.\nTraceback:\n"
    message += "".join(traceback.format_stack(frame))
    i.interact(message)


def listen() -> None:
    if os.name != "nt":  # SIGUSR1 is not supported on Windows
        signal.signal(signal.SIGUSR1, debug)  # Register handler


listen()


def to_java_compatible_path(path: str) -> str:
    if os.name == "nt":
        path = path.replace("\\", "/")
    return path


def _x509_common_name(value: str) -> x509.Name:
    return x509.Name([x509.NameAttribute(NameOID.COMMON_NAME, value)])


ServerInfo = namedtuple(
    "ServerInfo",
    "server_id client_port secure_client_port "
    "election_port leader_port admin_port peer_type",
)


class SSLCerts(TypedDict):
    """TypedDict for SSL certificate information."""

    ca_cert: x509.Certificate
    ca_key: asymmetric.rsa.RSAPrivateKey
    ca_cert_pem: bytes
    server_cert: x509.Certificate
    server_key: asymmetric.rsa.RSAPrivateKey
    client_cert: x509.Certificate
    client_key: asymmetric.rsa.RSAPrivateKey
    client_cert_pem: bytes
    client_key_pem: bytes
    truststore: jks.KeyStore
    keystore: jks.KeyStore


class SSLClientConfiguration(TypedDict):
    """TypedDict for SSL Client configuration."""

    client_key: bytes
    client_cert: bytes
    ca_cert: bytes


class ManagedZooKeeper:
    """Class to manage the running of a ZooKeeper instance for testing.

    Note: no attempt is made to probe the ZooKeeper instance is
    actually available, or that the selected port is free. In the
    future, we may want to do that, especially when run in a
    Hudson/Buildbot context, to ensure more test robustness."""

    def __init__(
        self,
        software_path: str,
        server_info: ServerInfo,
        peers: list[ServerInfo],
        *,
        classpath: str,
        configuration_entries: list[str],
        java_system_properties: list[str],
        ssl_configuration: SSLCerts,
        jaas_config: str | None = None,
    ):
        """Define the ZooKeeper test instance.

        @param install_path: The path to the install for ZK
        @param port: The port to run the managed ZK instance
        """
        self.install_path = software_path
        self._classpath = classpath
        self.server_info = server_info
        self.host = "127.0.0.1"
        self.peers = peers
        self.working_path: str = tempfile.mkdtemp()
        self._running: bool = False
        self.configuration_entries = configuration_entries
        self.java_system_properties = java_system_properties
        self.jaas_config = jaas_config
        self.ssl_configuration = ssl_configuration

    def run(self) -> None:
        """Run the ZooKeeper instance under a temporary directory.

        Writes ZK log messages to zookeeper.log in the current directory.
        """
        if self.running:
            return
        config_path = os.path.join(self.working_path, "zoo.cfg")
        jaas_config_path = os.path.join(self.working_path, "jaas.conf")
        log_path = os.path.join(self.working_path, "log")
        log4j_path = os.path.join(self.working_path, "log4j.properties")
        logback_path = os.path.join(self.working_path, "logback.xml")
        data_path = os.path.join(self.working_path, "data")
        truststore_path = os.path.join(self.working_path, "truststore.jks")
        keystore_path = os.path.join(self.working_path, "keystore.jks")

        # various setup steps
        if not os.path.exists(self.working_path):
            os.mkdir(self.working_path)
        if not os.path.exists(log_path):
            os.mkdir(log_path)
        if not os.path.exists(data_path):
            os.mkdir(data_path)

        try:
            self.ssl_configuration["truststore"].save(
                truststore_path, "apassword"
            )
            self.ssl_configuration["keystore"].save(keystore_path, "apassword")
        except Exception:
            log.exception("Unable to perform SSL configuration: ")
            raise

        with open(config_path, "w") as config:
            config.write(
                """
tickTime=2000
dataDir=%s
clientPort=%s
secureClientPort=%s
maxClientCnxns=0
admin.serverPort=%s
serverCnxnFactory=org.apache.zookeeper.server.NettyServerCnxnFactory
authProvider.1=org.apache.zookeeper.server.auth.SASLAuthenticationProvider
ssl.keyStore.location=%s
ssl.keyStore.password=apassword
ssl.trustStore.location=%s
ssl.trustStore.password=apassword
%s
"""
                % (
                    to_java_compatible_path(data_path),
                    self.server_info.client_port,
                    self.server_info.secure_client_port,
                    self.server_info.admin_port,
                    to_java_compatible_path(keystore_path),
                    to_java_compatible_path(truststore_path),
                    "\n".join(self.configuration_entries),
                )
            )

        # setup a replicated setup if peers are specified
        if self.peers:
            servers_cfg = []
            for p in chain((self.server_info,), self.peers):
                servers_cfg.append(
                    "server.%s=localhost:%s:%s:%s"
                    % (
                        p.server_id,
                        p.leader_port,
                        p.election_port,
                        p.peer_type,
                    )
                )

            with open(config_path, "a") as config:
                config.write(
                    """
initLimit=4
syncLimit=2
%s
peerType=%s
"""
                    % ("\n".join(servers_cfg), self.server_info.peer_type)
                )

        # Write server ids into datadir
        with open(os.path.join(data_path, "myid"), "w") as myid_file:
            myid_file.write(str(self.server_info.server_id))
        # Write JAAS configuration
        with open(jaas_config_path, "w") as jaas_file:
            jaas_file.write(self.jaas_config or "")
        with open(log4j_path, "w") as log4j:
            log4j.write(
                """
# DEFAULT: console appender only
log4j.rootLogger=INFO, ROLLINGFILE
log4j.appender.ROLLINGFILE.layout=org.apache.log4j.PatternLayout
log4j.appender.ROLLINGFILE.layout.ConversionPattern=%d{ISO8601} \
[myid:%X{myid}] - %-5p [%t:%C{1}@%L] - %m%n
log4j.appender.ROLLINGFILE=org.apache.log4j.RollingFileAppender
log4j.appender.ROLLINGFILE.Threshold=DEBUG
log4j.appender.ROLLINGFILE.File="""
                + to_java_compatible_path(
                    self.working_path + os.sep + "zookeeper.log\n"
                )
            )

        # ZooKeeper 3.8+ uses Logback. Supply both configurations so the
        # logging backend on the classpath selects its own configuration.
        with open(logback_path, "w") as logback:
            logback.write(
                """<configuration>
  <appender name="ZK" class="ch.qos.logback.core.rolling.RollingFileAppender">
    <file>${kazoo.log.file}</file>
    <rollingPolicy
        class="ch.qos.logback.core.rolling.FixedWindowRollingPolicy">
      <fileNamePattern>${kazoo.log.file}.%i</fileNamePattern>
      <maxIndex>1</maxIndex>
    </rollingPolicy>
    <triggeringPolicy
        class="ch.qos.logback.core.rolling.SizeBasedTriggeringPolicy">
      <maxFileSize>10MB</maxFileSize>
    </triggeringPolicy>
    <encoder>
      <pattern>%d{ISO8601} %-5level [%thread:%logger{36}] %msg%n</pattern>
    </encoder>
  </appender>
  <root level="INFO">
    <appender-ref ref="ZK"/>
  </root>
</configuration>
"""
            )

        args = (
            [
                "java",
                "-cp",
                self.classpath,
                # make_digest_acl_credential assumes UTF-8, but ZK decodes
                # digest auth packets using the JVM's default "charset"--which
                # depends on the environment.  Force it to use UTF-8 to avoid
                # test failures.
                "-Dfile.encoding=UTF-8",
                # "-Dlog4j.debug",
                "-Dreadonlymode.enabled=true",
                "-Dzookeeper.log.dir=%s" % log_path,
                "-Dzookeeper.root.logger=INFO,CONSOLE",
                "-Dlog4j.configuration=file:%s" % log4j_path,
                "-Dlogback.configurationFile=%s" % logback_path,
                "-Dkazoo.log.file=%s"
                % os.path.join(self.working_path, "zookeeper.log"),
                # OS X: Prevent java from appearing in menu bar, process dock
                # and from activation of the main workspace on run.
                "-Djava.awt.headless=true",
                # JAAS configuration for SASL authentication
                "-Djava.security.auth.login.config=%s" % jaas_config_path,
            ]
            + list(self.java_system_properties)
            + [
                "org.apache.zookeeper.server.quorum.QuorumPeerMain",
                config_path,
            ]
        )
        self.process = subprocess.Popen(args=args)
        log.info(
            "Started zookeeper process %s on port %s using args %s",
            self.process.pid,
            self.server_info.client_port,
            args,
        )
        self._running = True

    @property
    def classpath(self) -> str:
        """Get the classpath necessary to run ZooKeeper."""

        if self._classpath:
            return self._classpath

        # Two possibilities, as seen in zkEnv.sh:
        # Check for a release - top-level zookeeper-*.jar?
        jars = glob(os.path.join(self.install_path, "zookeeper-*.jar"))
        if jars:
            # Release build (`ant package`)
            jars.extend(glob(os.path.join(self.install_path, "lib", "*.jar")))
            jars.extend(glob(os.path.join(self.install_path, "*.jar")))
            # support for different file locations on Debian/Ubuntu
            jars.extend(glob(os.path.join(self.install_path, "log4j-*.jar")))
            jars.extend(
                glob(os.path.join(self.install_path, "slf4j-api-*.jar"))
            )
            jars.extend(
                glob(os.path.join(self.install_path, "slf4j-log4j*.jar"))
            )
        else:
            # Development build (plain `ant`)
            jars = glob(
                os.path.join(self.install_path, "build", "zookeeper-*.jar")
            )
            jars.extend(
                glob(os.path.join(self.install_path, "build", "lib", "*.jar"))
            )

        return os.pathsep.join(jars)

    @property
    def address(self) -> str:
        """Get the address of the ZooKeeper instance."""
        return "%s:%s" % (self.host, self.client_port)

    @property
    def secure_address(self) -> str:
        """Get the address of the SSL ZooKeeper instance."""
        return "%s:%s" % (self.host, self.secure_client_port)

    @property
    def running(self) -> bool:
        return self._running

    @property
    def client_port(self) -> Any:
        return self.server_info.client_port

    @property
    def secure_client_port(self) -> Any:
        return self.server_info.secure_client_port

    def reset(self) -> None:
        """Stop the zookeeper instance, cleaning out its on disk-data."""
        self.stop()
        shutil.rmtree(os.path.join(self.working_path, "data"), True)
        os.mkdir(os.path.join(self.working_path, "data"))
        with open(os.path.join(self.working_path, "data", "myid"), "w") as fh:
            fh.write(str(self.server_info.server_id))

    def stop(self) -> None:
        """Stop the Zookeeper instance, retaining on disk state."""
        if not self.running:
            return
        self.process.terminate()
        self.process.wait()
        if self.process.returncode != 0:
            log.warning(
                "Zookeeper process %s failed to terminate with"
                " non-zero return code (it terminated with %s return"
                " code instead)",
                self.process.pid,
                self.process.returncode,
            )
        self._running = False

    def destroy(self) -> None:
        """Stop the ZooKeeper instance and destroy its on disk-state"""
        # called by at exit handler, reimport to avoid cleanup race.
        self.stop()

        shutil.rmtree(self.working_path, True)

    def get_logs(self, num_lines: int = 100) -> list[str]:
        log_path = pathlib.Path(self.working_path, "zookeeper.log")
        if log_path.exists():
            with log_path.open("r") as log_file:
                lines = log_file.readlines()
            return lines[-num_lines:]
        return []


class ZookeeperCluster:
    def __init__(
        self,
        install_path: str,
        classpath: str,
        size: int,
        port_offset: int,
        observer_start_id: int,
        configuration_entries: list[str],
        java_system_properties: list[str],
        jaas_config: str | None,
    ):
        self._install_path = install_path
        self._classpath = classpath
        self._servers = []
        self._ssl_configuration = self._perform_ssl_certs_generation()

        # Calculate ports and peer group
        port = port_offset
        peers: list[ServerInfo] = []

        for i in range(size):
            server_id = i + 1
            if observer_start_id != -1 and server_id >= observer_start_id:
                peer_type = "observer"
            else:
                peer_type = "participant"
            info = ServerInfo(
                server_id,
                port,
                port + 4,
                port + 1,
                port + 2,
                port + 3,
                peer_type,
            )
            peers.append(info)
            port += 10

        # Instantiate Managed ZK Servers
        for i in range(size):
            server_peers = list(peers)
            server_info = server_peers.pop(i)
            self._servers.append(
                ManagedZooKeeper(
                    self._install_path,
                    server_info,
                    server_peers,
                    classpath=self._classpath,
                    configuration_entries=configuration_entries,
                    java_system_properties=java_system_properties,
                    jaas_config=jaas_config,
                    ssl_configuration=self._ssl_configuration,
                )
            )

    def __getitem__(self, k: int) -> ManagedZooKeeper:
        return self._servers[k]

    def __iter__(self) -> Iterator[ManagedZooKeeper]:
        return iter(self._servers)

    def start(self) -> None:
        # Zookeeper client expresses a preference for either lower ports or
        # lexicographical ordering of hosts, to ensure that all servers have a
        # chance to startup, start them in reverse order.
        for server in reversed(list(self)):
            server.run()
        # Giving the servers a moment to start, decreases the overall time
        # required for a client to successfully connect (2s vs. 4s without
        # the sleep).
        import time

        time.sleep(2)

    def stop(self) -> None:
        for server in self:
            server.stop()
        self._servers = []

    def terminate(self) -> None:
        for server in self:
            server.destroy()

    def reset(self) -> None:
        for server in self:
            server.reset()

    def get_logs(self) -> list[str]:
        logs = []
        for server in self:
            logs += server.get_logs()
        return logs

    def _perform_ssl_certs_generation(self) -> SSLCerts:
        ca_private_key = asymmetric.rsa.generate_private_key(
            public_exponent=65537, key_size=2048
        )
        ca_name = _x509_common_name("ca.kazoo.org")
        ca_public_key = ca_private_key.public_key()
        not_valid_before = datetime.datetime.now(tz=datetime.timezone.utc)
        not_valid_after = not_valid_before + datetime.timedelta(days=1)
        ca_cert = x509.CertificateBuilder(
            issuer_name=ca_name,
            subject_name=ca_name,
            public_key=ca_public_key,
            serial_number=1,
            not_valid_before=not_valid_before,
            not_valid_after=not_valid_after,
            extensions=[
                x509.Extension(
                    x509.BasicConstraints.oid,
                    critical=True,
                    value=x509.BasicConstraints(ca=True, path_length=0),
                ),
                x509.Extension(
                    x509.KeyUsage.oid,
                    critical=True,
                    value=x509.KeyUsage(
                        digital_signature=False,
                        content_commitment=False,
                        key_encipherment=False,
                        data_encipherment=False,
                        key_agreement=False,
                        key_cert_sign=True,
                        crl_sign=True,
                        encipher_only=False,
                        decipher_only=False,
                    ),
                ),
                x509.Extension(
                    x509.SubjectKeyIdentifier.oid,
                    critical=False,
                    value=x509.SubjectKeyIdentifier.from_public_key(
                        ca_public_key
                    ),
                ),
            ],
        ).sign(ca_private_key, hashes.SHA256())

        # generate server cert
        server_private_key = asymmetric.rsa.generate_private_key(
            public_exponent=65537, key_size=2048
        )
        server_public_key = server_private_key.public_key()

        server_cert = x509.CertificateBuilder(
            issuer_name=ca_name,
            subject_name=_x509_common_name("localhost"),
            public_key=server_public_key,
            serial_number=2,
            not_valid_before=not_valid_before,
            not_valid_after=not_valid_after,
        ).sign(ca_private_key, hashes.SHA256())

        # generate client cert
        client_private_key = asymmetric.rsa.generate_private_key(
            public_exponent=65537, key_size=2048
        )
        client_public_key = client_private_key.public_key()

        client_cert = x509.CertificateBuilder(
            issuer_name=ca_name,
            subject_name=_x509_common_name("client"),
            public_key=client_public_key,
            serial_number=3,
            not_valid_before=not_valid_before,
            not_valid_after=not_valid_after,
        ).sign(ca_private_key, hashes.SHA256())

        dumped_ca_cert = ca_cert.public_bytes(serialization.Encoding.DER)

        tce = jks.TrustedCertEntry.new("kazoo ca", dumped_ca_cert)
        truststore = jks.KeyStore.new("jks", [tce])

        dumped_server_cert = server_cert.public_bytes(
            serialization.Encoding.DER
        )
        dumped_server_key = server_private_key.private_bytes(
            encoding=serialization.Encoding.DER,
            format=serialization.PrivateFormat.TraditionalOpenSSL,
            encryption_algorithm=serialization.NoEncryption(),
        )

        server_pke = jks.PrivateKeyEntry.new(
            "server cert", [dumped_server_cert], dumped_server_key, "rsa_raw"
        )

        keystore = jks.KeyStore.new("jks", [server_pke])

        return {
            "ca_cert": ca_cert,
            "ca_key": ca_private_key,
            "ca_cert_pem": ca_cert.public_bytes(serialization.Encoding.PEM),
            "server_cert": server_cert,
            "server_key": server_private_key,
            "client_cert": client_cert,
            "client_key": client_private_key,
            "client_cert_pem": client_cert.public_bytes(
                serialization.Encoding.PEM
            ),
            "client_key_pem": client_private_key.private_bytes(
                encoding=serialization.Encoding.PEM,
                format=serialization.PrivateFormat.TraditionalOpenSSL,
                encryption_algorithm=serialization.NoEncryption(),
            ),
            "truststore": truststore,
            "keystore": keystore,
        }

    def get_ssl_client_configuration(self) -> SSLClientConfiguration:
        return {
            "client_key": self._ssl_configuration["client_key_pem"],
            "client_cert": self._ssl_configuration["client_cert_pem"],
            "ca_cert": self._ssl_configuration["ca_cert_pem"],
        }
