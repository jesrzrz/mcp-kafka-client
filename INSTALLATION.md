# Installation and Configuration Guide

Detailed instructions for installing and configuring the Kafka MCP Server.

## 📋 Prerequisites

### Required Software

- **Python 3.10 or higher**
  ```bash
  python --version  # Should show 3.10 or higher
  ```

- **pip** (Python package manager)
  ```bash
  pip --version
  ```

- **Git** (optional, to clone the repository)
  ```bash
  git --version
  ```

### Required Services

- **Kafka Cluster** with network access
- **Schema Registry** (Confluent Schema Registry)
- **SASL credentials** (username and password)
- **SSL/TLS certificates** (CA certificate required)

## 🚀 Installation

### Option 1: Local Installation (Development)

1. **Navigate to the project directory**
   ```bash
   cd /Users/jesus.rodriguez/Documents/mcps/kafka-mcp-server
   ```

2. **Create virtual environment**
   ```bash
   python -m venv venv
   ```

3. **Activate virtual environment**

   **On macOS/Linux:**
   ```bash
   source venv/bin/activate
   ```

   **On Windows (PowerShell):**
   ```powershell
   .\venv\Scripts\Activate.ps1
   ```

   **On Windows (CMD):**
   ```cmd
   venv\Scripts\activate.bat
   ```

4. **Update pip**
   ```bash
   pip install --upgrade pip
   ```

5. **Install dependencies**
   ```bash
   pip install -r requirements.txt
   ```

6. **Verify installation**
   ```bash
   python -c "import kafka_mcp; print('OK')"
   ```

### Option 2: Installation with Poetry (Recommended for production)

1. **Install Poetry** (if you don't have it)
   ```bash
   curl -sSL https://install.python-poetry.org | python3 -
   ```

2. **Install project with Poetry**
   ```bash
   cd kafka-mcp-server
   poetry install
   ```

3. **Activate Poetry environment**
   ```bash
   poetry shell
   ```

## ⚙️ Configuration

### 1. Environment Variables

Create a `.env` file in the project root:

```bash
cp .env.example .env
```

Edit `.env` with your real credentials:

```env
# === KAFKA CONFIGURATION ===
KAFKA_BOOTSTRAP_SERVERS=kafka-broker.example.com:9092

# === KAFKA SECURITY ===
KAFKA_SECURITY_PROTOCOL=SASL_SSL
KAFKA_SASL_MECHANISM=PLAIN  # or SCRAM-SHA-256, SCRAM-SHA-512

# === KAFKA SASL AUTHENTICATION ===
KAFKA_SASL_USERNAME=your-username
KAFKA_SASL_PASSWORD=your-password

# === SSL/TLS CERTIFICATES ===
KAFKA_SSL_CA_LOCATION=/path/to/ca-cert.pem
# Optional: For mutual TLS
# KAFKA_SSL_CERTIFICATE_LOCATION=/path/to/client-cert.pem
# KAFKA_SSL_KEY_LOCATION=/path/to/client-key.pem
# KAFKA_SSL_KEY_PASSWORD=key-password

# === SCHEMA REGISTRY CONFIGURATION ===
SCHEMA_REGISTRY_URL=https://schema-registry.example.com
# Optional: If Schema Registry requires authentication
# SCHEMA_REGISTRY_BASIC_AUTH_USER_INFO=username:password
```

### 2. Obtain Kafka Credentials

Contact your Kafka administrator to obtain:

#### SASL Credentials
- **Username** - Use in `KAFKA_SASL_USERNAME`
- **Password** - Use in `KAFKA_SASL_PASSWORD`

#### SSL/TLS Certificates
- **CA Certificate** (required) - Use in `KAFKA_SSL_CA_LOCATION`
  - File format: `.pem`, `.crt`, or `.cer`
  - This verifies the Kafka broker's identity

- **Client Certificate** (optional, for mutual TLS)
  - Certificate file - Use in `KAFKA_SSL_CERTIFICATE_LOCATION`
  - Private key file - Use in `KAFKA_SSL_KEY_LOCATION`
  - Private key password (if encrypted) - Use in `KAFKA_SSL_KEY_PASSWORD`

#### Store Certificates Securely

Create a directory for certificates:

```bash
mkdir -p ~/.kafka/certs
chmod 700 ~/.kafka/certs
```

Copy your certificates there:

```bash
cp ca-cert.pem ~/.kafka/certs/
chmod 600 ~/.kafka/certs/*.pem
```

For detailed information on obtaining and converting certificates, see [AUTHENTICATION_GUIDE.md](AUTHENTICATION_GUIDE.md).

### 3. Verify Connectivity

#### Kafka connectivity test

```bash
# On Linux/Mac
nc -zv your-kafka-broker.com 9092

# On Windows (PowerShell)
Test-NetConnection -ComputerName your-kafka-broker.com -Port 9092
```

#### Schema Registry connectivity test

```bash
curl https://your-schema-registry.com/subjects
```

You should receive a list of subjects (it may be empty).

#### SASL/SSL Authentication test

```bash
# Run validation script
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

print('\n✅ Configuration is valid!')
"
```

If you see "✅ Configuration is valid!", authentication is properly configured!

## 🔧 Configuration in Claude Desktop

### 1. Locate configuration file

**macOS:**
```
~/Library/Application Support/Claude/claude_desktop_config.json
```

**Windows:**
```
%APPDATA%\Claude\claude_desktop_config.json
```

**Linux:**
```
~/.config/Claude/claude_desktop_config.json
```

### 2. Edit configuration

Open the file and add (or modify if it already exists):

```json
{
  "mcpServers": {
    "kafka": {
      "command": "python",
      "args": ["-m", "kafka_mcp.server"],
      "cwd": "/absolute/path/to/kafka-mcp-server",
      "env": {
        "KAFKA_BOOTSTRAP_SERVERS": "kafka-broker.example.com:9092",
        "KAFKA_SECURITY_PROTOCOL": "SASL_SSL",
        "KAFKA_SASL_MECHANISM": "PLAIN",
        "KAFKA_SASL_USERNAME": "your-username",
        "KAFKA_SASL_PASSWORD": "your-password",
        "KAFKA_SSL_CA_LOCATION": "/path/to/ca-cert.pem",
        "SCHEMA_REGISTRY_URL": "https://schema-registry.example.com"
      }
    }
  }
}
```

**⚠️ IMPORTANT:**
- The path in `cwd` must be **ABSOLUTE**, not relative
- On Windows use escaped backslashes: `C:\\Users\\...`
- **DO NOT** include secrets in Git repositories

### 3. Use Python venv variables

If you prefer to use the venv's Python (recommended):

```json
{
  "mcpServers": {
    "kafka": {
      "command": "/absolute/path/to/kafka-mcp-server/venv/bin/python",
      "args": ["-m", "kafka_mcp.server"],
      "cwd": "/absolute/path/to/kafka-mcp-server"
    }
  }
}
```

And use the `.env` file for environment variables (more secure).

### 4. Restart Claude Desktop

After editing the configuration:
1. Close Claude Desktop completely (⌘+Q on Mac, Alt+F4 on Windows)
2. Reopen
3. Kafka tools should be available

### 5. Verify it works

In Claude Desktop, type:
```
List the Kafka topics
```

If you see a list (even if empty), it works! 🎉

## 🐛 Troubleshooting

### Error: `ModuleNotFoundError: No module named 'kafka_mcp'`

**Cause:** Python cannot find the module.

**Solution:**
```bash
# Verify you are in the correct directory
pwd

# Reinstall dependencies
pip install -r requirements.txt

# Or with absolute path to venv's Python
/full/path/to/venv/bin/python -m pip install -r requirements.txt
```

### Error: `CA certificate not found` or `SSL handshake failed`

**Cause:** SSL certificate issues (missing file, incorrect path, or wrong certificate).

**Solution:**
1. Verify the certificate file exists: `ls -l /path/to/ca-cert.pem`
2. Check file permissions: `chmod 600 /path/to/ca-cert.pem`
3. Verify it's a valid certificate: `openssl x509 -in /path/to/ca-cert.pem -text -noout`
4. See [AUTHENTICATION_GUIDE.md](AUTHENTICATION_GUIDE.md) for detailed SSL troubleshooting

### Error: `Authentication failed`

**Cause:** Incorrect SASL username or password.

**Solution:**
1. Verify `KAFKA_SASL_USERNAME` and `KAFKA_SASL_PASSWORD` are correct
2. Check there are no extra spaces or special characters
3. Verify the SASL mechanism matches your Kafka cluster (PLAIN, SCRAM-SHA-256, etc.)
4. Test connectivity with the validation script from section 3

### Error: `Connection timeout` or `Failed to resolve broker`

**Cause:** No connectivity to Kafka.

**Solution:**
1. Verify `KAFKA_BOOTSTRAP_SERVERS` (without `http://` or `https://`)
2. Test connectivity with `nc` or `Test-NetConnection`
3. Verify firewall/VPN if Kafka is on a private network
4. Ensure the port is correct (usually 9092 for SASL_SSL)

### Error: `Schema Registry error 401`

**Cause:** Schema Registry requires authentication.

**Solution:**
Add credentials in `.env`:
```env
SCHEMA_REGISTRY_BASIC_AUTH_USER_INFO=username:password
```

### Claude Desktop doesn't show the tools

**Cause:** Incorrect configuration or Claude not restarted.

**Solution:**
1. Verify that `cwd` is an ABSOLUTE path
2. Verify that the Python command is correct (`which python` on Mac/Linux)
3. Restart Claude Desktop **completely**
4. Review logs: Claude Desktop → Help → View Logs

### Dependencies don't install

**Cause:** Incorrect Python version or outdated pip.

**Solution:**
```bash
# Verify version
python --version  # Must be 3.10+

# Update pip
pip install --upgrade pip

# Install with verbose
pip install -v -r requirements.txt
```

## 🔒 Security

### ⚠️ Recommended practices:

1. **NEVER** commit the `.env` file to Git
   - It's already in `.gitignore`, but always verify

2. **Rotate credentials regularly**
   - Change passwords every 3-6 months
   - Update certificates before expiration

3. **Use minimum necessary permissions**
   - Only grant required Kafka ACLs
   - Don't use admin credentials for applications

4. **In production, use secret management services**
   - Azure Key Vault
   - AWS Secrets Manager
   - HashiCorp Vault

5. **Secure certificate files**
   - Use restrictive permissions (600 or 400)
   - Store in secure locations outside project directory
   - Never commit certificates to Git

6. **Secure logs**
   - Passwords and tokens are not logged
   - Review logs to ensure no credentials leak

## 📊 Final Verification

Run these commands to verify everything is properly configured:

```bash
# 1. Verify Python
python --version

# 2. Verify dependencies
pip list | grep -E "confluent-kafka|avro|mcp"

# 3. Verify configuration
python -c "from kafka_mcp.config import settings; print('Config OK')"

# 4. Verify SASL/SSL authentication
python -c "from kafka_mcp.auth import get_kafka_config, validate_ssl_files; validate_ssl_files(); get_kafka_config(); print('Auth OK')"

# 5. Run server (Ctrl+C to exit)
python -m kafka_mcp.server
```

If all pass without errors, you're ready! 🚀

## 📚 Next Steps

- Read [QUICK_START.md](QUICK_START.md) for first steps
- Review [EXAMPLES.md](EXAMPLES.md) for use cases
- Check [README.md](README.md) for complete documentation

## 🆘 Support

If you have problems:
1. Review this complete guide
2. Check the Troubleshooting section
3. Verify Claude Desktop logs
4. Review MCP server logs

Good luck! 🎉
