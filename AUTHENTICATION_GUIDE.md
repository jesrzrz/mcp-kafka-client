# SASL/SSL Authentication Guide for Kafka

This guide explains how to configure authentication for the Kafka MCP Server using **SASL** (username/password) with **SSL/TLS** (certificates).

## 📋 Table of Contents

- [Basic Concepts](#basic-concepts)
- [Authentication Types](#authentication-types)
- [Step-by-Step Configuration](#step-by-step-configuration)
- [Obtaining Certificates](#obtaining-certificates)
- [SASL Mechanisms](#sasl-mechanisms)
- [Troubleshooting](#troubleshooting)

## Basic Concepts

### What is SASL?
**SASL** (Simple Authentication and Security Layer) is a framework for authentication that supports different mechanisms (PLAIN, SCRAM, etc.). In Kafka, it is used to authenticate clients with username and password.

### What is SSL/TLS?
**SSL/TLS** provides encryption for communication between client and server. SSL certificates are used to:
1. **Encrypt** communication (no one can read data in transit)
2. **Verify** the server's identity (prevent man-in-the-middle attacks)
3. **Optional**: Mutual authentication (the server also verifies the client)

### SASL_SSL
The **SASL_SSL** combination means:
- **Authentication** via username/password (SASL)
- **Encryption** via TLS (SSL)
- It is the **most common and recommended** configuration for Kafka in production

## Authentication Types

### 1. SASL_SSL (RECOMMENDED) ✅
```env
KAFKA_SECURITY_PROTOCOL=SASL_SSL
KAFKA_SASL_MECHANISM=PLAIN  # or SCRAM-SHA-256
KAFKA_SASL_USERNAME=your-username
KAFKA_SASL_PASSWORD=your-password
KAFKA_SSL_CA_LOCATION=/path/to/ca-cert.pem
```

**Advantages:**
- Username/password + encryption
- Perfect balance between security and ease of use
- Supported by most Kafka clusters

### 2. SASL_PLAINTEXT ⚠️
```env
KAFKA_SECURITY_PROTOCOL=SASL_PLAINTEXT
KAFKA_SASL_MECHANISM=PLAIN
KAFKA_SASL_USERNAME=your-username
KAFKA_SASL_PASSWORD=your-password
```

**Advantages:**
- Simpler, does not require certificates

**Disadvantages:**
- ❌ No encryption (data and credentials in plain text)
- ❌ **NOT RECOMMENDED for production**
- ⚠️ Only for local development

### 3. SSL (Mutual TLS)
```env
KAFKA_SECURITY_PROTOCOL=SSL
KAFKA_SSL_CA_LOCATION=/path/to/ca-cert.pem
KAFKA_SSL_CERTIFICATE_LOCATION=/path/to/client-cert.pem
KAFKA_SSL_KEY_LOCATION=/path/to/client-key.pem
```

**Advantages:**
- Very secure (certificate-based authentication)

**Disadvantages:**
- More complex to manage
- Requires managing client certificates
- Less flexible than SASL

### 4. PLAINTEXT ❌
```env
KAFKA_SECURITY_PROTOCOL=PLAINTEXT
```

**❌ NEVER use in production**
- No authentication
- No encryption
- Only for local testing

## Step-by-Step Configuration

### Step 1: Obtain Credentials

Contact your Kafka administrator to obtain:

1. **SASL Credentials:**
   - Username
   - Password

2. **SSL Certificates:**
   - CA Certificate (ca-cert.pem)
   - Optional: Client certificate + private key

### Step 2: Save Certificates

Create a directory for certificates:

```bash
mkdir -p ~/.kafka/certs
```

Save the certificates there:

```bash
~/.kafka/certs/
├── ca-cert.pem         # CA Certificate (required)
├── client-cert.pem     # Client certificate (optional)
└── client-key.pem      # Private key (optional)
```

Ensure they have the correct permissions:

```bash
chmod 600 ~/.kafka/certs/*.pem
```

### Step 3: Configure Environment Variables

Edit your `.env` file:

```env
# Kafka Brokers
KAFKA_BOOTSTRAP_SERVERS=kafka.example.com:9092

# Security
KAFKA_SECURITY_PROTOCOL=SASL_SSL
KAFKA_SASL_MECHANISM=PLAIN

# Authentication
KAFKA_SASL_USERNAME=my-username
KAFKA_SASL_PASSWORD=my-secure-password

# SSL Certificates
KAFKA_SSL_CA_LOCATION=/Users/your-username/.kafka/certs/ca-cert.pem

# Schema Registry
SCHEMA_REGISTRY_URL=https://schema-registry.example.com
```

### Step 4: Verify Configuration

Run the validation script:

```bash
python -c "
from kafka_mcp.auth import get_kafka_config, validate_ssl_files
from kafka_mcp.config import settings

print('Validating SSL certificates...')
validate_ssl_files()

print('\nKafka Configuration:')
config = get_kafka_config()
for key, value in config.items():
    if 'password' in key.lower():
        print(f'{key}: ****')
    else:
        print(f'{key}: {value}')

print('\n✅ Valid configuration!')
"
```

## Obtaining Certificates

### Option 1: From Kafka Administrator

The simplest way is to ask the Kafka administrator:

```
"I need the CA certificate to connect to Kafka with TLS"
```

They will give you a file like `ca-cert.pem` or `kafka-ca.crt`.

### Option 2: Export from System

If Kafka uses a certificate from a public CA, you can use system certificates:

**On macOS:**
```bash
# Export system certificates
security find-certificate -a -p /System/Library/Keychains/SystemRootCertificates.keychain > ca-bundle.pem
```

**On Linux:**
```bash
# Use system CA bundle
cp /etc/ssl/certs/ca-bundle.crt ~/.kafka/certs/ca-cert.pem
# Or on some distros:
cp /etc/ssl/certs/ca-certificates.crt ~/.kafka/certs/ca-cert.pem
```

### Option 3: Obtain from Server (development)

⚠️ Only for development/testing:

```bash
# Get certificate from Kafka server
openssl s_client -connect kafka.example.com:9092 -showcerts < /dev/null 2>/dev/null | \
openssl x509 -outform PEM > ~/.kafka/certs/ca-cert.pem
```

### Convert Certificates

If you have certificates in other formats:

**DER to PEM:**
```bash
openssl x509 -inform DER -in certificate.der -out certificate.pem
```

**P12/PFX to PEM:**
```bash
# Extract certificate
openssl pkcs12 -in certificate.p12 -clcerts -nokeys -out client-cert.pem

# Extract private key
openssl pkcs12 -in certificate.p12 -nocerts -nodes -out client-key.pem
```

**JKS (Java KeyStore) to PEM:**
```bash
# First convert to P12
keytool -importkeystore \
  -srckeystore kafka.keystore.jks \
  -destkeystore kafka.keystore.p12 \
  -srcstoretype JKS \
  -deststoretype PKCS12

# Then follow P12 to PEM steps
```

## SASL Mechanisms

### PLAIN

**Usage:**
```env
KAFKA_SASL_MECHANISM=PLAIN
```

**Characteristics:**
- Simplest and most compatible
- Username and password in each request
- Secure if used with TLS (SASL_SSL)

**When to use:**
- Standard Kafka
- Confluent Cloud
- Most Kafka providers

### SCRAM-SHA-256

**Usage:**
```env
KAFKA_SASL_MECHANISM=SCRAM-SHA-256
```

**Characteristics:**
- Salted Challenge Response Authentication Mechanism
- Password never travels over the network
- More secure than PLAIN
- Protection against replay attacks

**When to use:**
- When the Kafka cluster supports it
- For greater security
- Kafka 0.10.2.0+

### SCRAM-SHA-512

**Usage:**
```env
KAFKA_SASL_MECHANISM=SCRAM-SHA-512
```

**Characteristics:**
- Same as SCRAM-SHA-256 but with SHA-512
- Even more secure (stronger hash)

**When to use:**
- Maximum security
- Modern clusters
- When performance is not critical

## Advanced Configuration

### Mutual TLS (Client Certificate Authentication)

Some clusters require the **client to also present a certificate**:

```env
KAFKA_SECURITY_PROTOCOL=SASL_SSL
KAFKA_SASL_MECHANISM=PLAIN
KAFKA_SASL_USERNAME=my-username
KAFKA_SASL_PASSWORD=my-password

# Certificates
KAFKA_SSL_CA_LOCATION=/path/to/ca-cert.pem
KAFKA_SSL_CERTIFICATE_LOCATION=/path/to/client-cert.pem
KAFKA_SSL_KEY_LOCATION=/path/to/client-key.pem
```

If the private key is password-protected:

```env
KAFKA_SSL_KEY_PASSWORD=key-password
```

### Multiple Brokers

If you have multiple brokers:

```env
KAFKA_BOOTSTRAP_SERVERS=kafka1.example.com:9092,kafka2.example.com:9092,kafka3.example.com:9092
```

## Troubleshooting

### Error: "CA certificate not found"

**Cause:** The CA certificate file does not exist or the path is incorrect.

**Solution:**
```bash
# Verify that the file exists
ls -l /path/to/ca-cert.pem

# Check permissions
chmod 600 /path/to/ca-cert.pem

# Verify it's a valid certificate
openssl x509 -in /path/to/ca-cert.pem -text -noout
```

### Error: "SSL handshake failed"

**Cause:** The CA certificate does not match the Kafka server's certificate.

**Solution:**
1. Verify you have the correct CA certificate
2. Try obtaining the server's certificate:
```bash
openssl s_client -connect kafka.example.com:9092 -showcerts
```

### Error: "Authentication failed"

**Cause:** Incorrect username or password.

**Solution:**
1. Verify credentials
2. Ensure there are no extra spaces
3. Verify the SASL mechanism (PLAIN, SCRAM-SHA-256, etc.)

### Error: "Broker version too old"

**Cause:** The SASL mechanism is not supported by the Kafka version.

**Solution:**
- SCRAM requires Kafka 0.10.2+
- Use PLAIN for older versions

### Error: "Certificate verify failed"

**Cause:** The server's certificate cannot be verified with the CA.

**Solution:**
1. Verify that the CA certificate is correct
2. If it's a self-signed certificate, ensure you have the correct cert
3. Consider using the system's CA bundle

### Connectivity Testing

```bash
# Test 1: Basic port connectivity
nc -zv kafka.example.com 9092

# Test 2: SSL handshake
openssl s_client -connect kafka.example.com:9092

# Test 3: With confluent-kafka (Python)
python -c "
from confluent_kafka.admin import AdminClient
config = {
    'bootstrap.servers': 'kafka.example.com:9092',
    'security.protocol': 'SASL_SSL',
    'sasl.mechanism': 'PLAIN',
    'sasl.username': 'username',
    'sasl.password': 'password',
    'ssl.ca.location': '/path/to/ca-cert.pem'
}
admin = AdminClient(config)
metadata = admin.list_topics(timeout=10)
print(f'Topics: {len(metadata.topics)}')
"
```

## Best Practices

### Security

1. ✅ **Always use SASL_SSL** in production
2. ✅ **Use SCRAM** if possible (more secure than PLAIN)
3. ✅ **Store credentials in `.env`** (never in code)
4. ✅ **Use restrictive permissions** on certificate files (600)
5. ✅ **Rotate passwords** regularly
6. ❌ **Never use PLAINTEXT** in production
7. ❌ **Never commit `.env`** to Git

### Certificates

1. ✅ **Use absolute paths** for certificates
2. ✅ **Verify that certificates don't expire**
3. ✅ **Keep backups** of certificates
4. ✅ **Document the origin** of each certificate

### Troubleshooting

1. ✅ **Test with openssl** first
2. ✅ **Check client logs**
3. ✅ **Check Kafka broker logs**
4. ✅ **Use debugging tools** (Wireshark if necessary)

## Complete Examples

### Confluent Cloud

```env
KAFKA_BOOTSTRAP_SERVERS=pkc-xxx.us-east-1.aws.confluent.cloud:9092
KAFKA_SECURITY_PROTOCOL=SASL_SSL
KAFKA_SASL_MECHANISM=PLAIN
KAFKA_SASL_USERNAME=your-api-key
KAFKA_SASL_PASSWORD=your-api-secret
KAFKA_SSL_CA_LOCATION=/path/to/ca-cert.pem

SCHEMA_REGISTRY_URL=https://psrc-xxx.us-east-1.aws.confluent.cloud
SCHEMA_REGISTRY_BASIC_AUTH_USER_INFO=sr-api-key:sr-api-secret
```

### Amazon MSK

```env
KAFKA_BOOTSTRAP_SERVERS=b-1.xxx.kafka.us-east-1.amazonaws.com:9096
KAFKA_SECURITY_PROTOCOL=SASL_SSL
KAFKA_SASL_MECHANISM=SCRAM-SHA-512
KAFKA_SASL_USERNAME=your-msk-username
KAFKA_SASL_PASSWORD=your-msk-password
KAFKA_SSL_CA_LOCATION=/path/to/AmazonRootCA1.pem
```

### Azure Event Hubs (with Kafka)

```env
KAFKA_BOOTSTRAP_SERVERS=your-namespace.servicebus.windows.net:9093
KAFKA_SECURITY_PROTOCOL=SASL_SSL
KAFKA_SASL_MECHANISM=PLAIN
KAFKA_SASL_USERNAME=$ConnectionString
KAFKA_SASL_PASSWORD=Endpoint=sb://your-namespace.servicebus.windows.net/;SharedAccessKeyName=...
KAFKA_SSL_CA_LOCATION=/path/to/ca-bundle.pem
```

## Resources

- [Confluent: Security](https://docs.confluent.io/platform/current/security/index.html)
- [Apache Kafka: Security](https://kafka.apache.org/documentation/#security)
- [SASL Authentication](https://kafka.apache.org/documentation/#security_sasl)
- [SSL/TLS Encryption](https://kafka.apache.org/documentation/#security_ssl)
