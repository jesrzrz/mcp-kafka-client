# Security Policy

## Reporting Security Issues

If you discover a security vulnerability in this project, please report it by emailing the maintainer directly. **Do not create a public GitHub issue.**

Please include:
- Description of the vulnerability
- Steps to reproduce
- Potential impact
- Suggested fix (if any)

## Security Best Practices

### For Users

#### 1. Protect Your Credentials

**DO:**
- ✅ Store credentials in `.env` file (never committed to Git)
- ✅ Use strong, unique passwords
- ✅ Rotate credentials regularly
- ✅ Use restrictive file permissions (chmod 600)
- ✅ Use environment variables in production

**DON'T:**
- ❌ Never commit `.env` to version control
- ❌ Never hard-code credentials in code
- ❌ Never share credentials in public channels
- ❌ Never use default/weak passwords
- ❌ Never store credentials in plain text files with broad permissions

#### 2. Certificate Management

**DO:**
- ✅ Store certificates in a secure directory (e.g., `~/.kafka/certs`)
- ✅ Use absolute paths to certificates
- ✅ Set restrictive permissions: `chmod 600 *.pem`
- ✅ Keep certificates up to date
- ✅ Back up certificates securely

**DON'T:**
- ❌ Never commit certificates to version control
- ❌ Never share private keys
- ❌ Never use expired certificates
- ❌ Never store certificates in public directories

#### 3. Network Security

**DO:**
- ✅ Always use SASL_SSL in production
- ✅ Verify SSL certificates
- ✅ Use VPN when accessing Kafka from untrusted networks
- ✅ Keep Kafka and dependencies updated

**DON'T:**
- ❌ Never use PLAINTEXT protocol in production
- ❌ Never disable SSL certificate verification
- ❌ Never expose Kafka directly to the internet

#### 4. Before Committing

Always run the security check script before committing:

```bash
./check_secrets.sh
```

This script will:
- ✅ Check for `.env` files
- ✅ Scan for certificate files
- ✅ Search for potential secrets in code
- ✅ Check for large files that might be sensitive

### For Contributors

#### 1. Code Review Checklist

Before submitting a PR, ensure:

- [ ] No credentials in code
- [ ] No certificate files included
- [ ] `.env.example` has placeholder values only
- [ ] All sensitive data uses environment variables
- [ ] Security check script passes
- [ ] Dependencies are up to date

#### 2. Dependency Security

- Use `pip-audit` to check for vulnerable dependencies:
  ```bash
  pip install pip-audit
  pip-audit
  ```

- Keep dependencies updated:
  ```bash
  pip install --upgrade -r requirements.txt
  ```

#### 3. Secure Coding Practices

**Input Validation:**
- Validate all user inputs
- Sanitize file paths
- Check certificate file permissions

**Error Handling:**
- Don't expose sensitive information in error messages
- Log errors securely (no passwords/tokens in logs)

**Logging:**
- Never log passwords, tokens, or secrets
- Sanitize logs before writing

## What Gets Ignored by Git

The `.gitignore` file is configured to prevent committing:

- Environment files (`.env`, `.env.*`)
- Certificates and keys (`*.pem`, `*.key`, `*.crt`, etc.)
- SSH keys
- Database files (`*.db`, `*.sqlite`)
- Credentials files

## Security Features

### 1. Environment Variable Protection

All sensitive configuration is loaded from environment variables:

```python
from kafka_mcp.config import settings

# Credentials are never hard-coded
username = settings.kafka_sasl_username
password = settings.kafka_sasl_password
```

### 2. Certificate Validation

The application validates certificates before use:

```python
from kafka_mcp.auth import validate_ssl_files

# Validates existence and permissions
validate_ssl_files()
```

### 3. Secure Logging

Passwords and tokens are never logged:

```python
logger.info(f"SASL username: {settings.kafka_sasl_username}")
# Password is NOT logged
```

## Security Checklist for Production

Before deploying to production:

- [ ] All credentials stored in secure vault (e.g., AWS Secrets Manager, Azure Key Vault)
- [ ] Certificates from trusted CA
- [ ] SASL_SSL protocol enabled
- [ ] Strong passwords (minimum 16 characters)
- [ ] SCRAM-SHA-256 or SCRAM-SHA-512 (not PLAIN)
- [ ] Regular credential rotation policy in place
- [ ] Monitoring and alerting configured
- [ ] Backups of certificates in secure location
- [ ] Access logs enabled
- [ ] Principle of least privilege applied

## Known Security Considerations

### SASL/PLAIN

When using SASL/PLAIN mechanism:
- Passwords are transmitted in each request
- **MUST** be used with TLS (SASL_SSL)
- Consider upgrading to SCRAM for better security

### Certificate Expiration

- Certificates expire and must be renewed
- Set up monitoring for certificate expiration
- Plan renewal process before expiration

### Credential Exposure

If credentials are accidentally committed:

1. **Rotate immediately** - Change passwords/regenerate certificates
2. **Remove from Git history** - Use `git filter-branch` or BFG Repo-Cleaner
3. **Revoke access** - Invalidate exposed credentials in Kafka
4. **Audit access logs** - Check for unauthorized access
5. **Notify team** - Inform relevant parties

Example removal from Git history:
```bash
# Using BFG (recommended)
bfg --delete-files .env
bfg --delete-files '*.pem'
git reflog expire --expire=now --all
git gc --prune=now --aggressive

# Force push (WARNING: Requires team coordination)
git push origin --force --all
```

## Additional Resources

- [OWASP Secrets Management Cheat Sheet](https://cheatsheetseries.owasp.org/cheatsheets/Secrets_Management_Cheat_Sheet.html)
- [Kafka Security Documentation](https://kafka.apache.org/documentation/#security)
- [NIST Password Guidelines](https://pages.nist.gov/800-63-3/sp800-63b.html)

## Contact

For security concerns, please contact: [Your Contact Information]

---

**Remember:** Security is everyone's responsibility. When in doubt, ask!
