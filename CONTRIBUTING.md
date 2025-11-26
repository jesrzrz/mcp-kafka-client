# Contributing to Kafka MCP Server

Thank you for your interest in contributing! This document provides guidelines for contributing to the project.

## Table of Contents

- [Code of Conduct](#code-of-conduct)
- [Getting Started](#getting-started)
- [Development Setup](#development-setup)
- [Making Changes](#making-changes)
- [Testing](#testing)
- [Submitting Changes](#submitting-changes)
- [Code Style](#code-style)
- [Security](#security)

## Code of Conduct

- Be respectful and constructive
- Welcome newcomers and help them learn
- Focus on what is best for the community
- Show empathy towards others

## Getting Started

1. **Fork the repository** on GitHub
2. **Clone your fork** locally:
   ```bash
   git clone https://github.com/YOUR-USERNAME/kafka-mcp-server.git
   cd kafka-mcp-server
   ```

3. **Add upstream remote**:
   ```bash
   git remote add upstream https://github.com/ORIGINAL-OWNER/kafka-mcp-server.git
   ```

## Development Setup

1. **Create a virtual environment**:
   ```bash
   python -m venv venv
   source venv/bin/activate  # On Windows: venv\Scripts\activate
   ```

2. **Install dependencies**:
   ```bash
   pip install -r requirements.txt
   pip install -r requirements-dev.txt  # If available
   ```

3. **Configure environment**:
   ```bash
   cp .env.example .env
   # Edit .env with your test Kafka credentials
   ```

4. **Run tests** (if available):
   ```bash
   pytest
   ```

## Making Changes

### Branch Naming

Create a descriptive branch name:

- `feature/add-json-schema-support` - For new features
- `fix/connection-timeout-issue` - For bug fixes
- `docs/update-installation-guide` - For documentation
- `refactor/simplify-auth-logic` - For code refactoring

```bash
git checkout -b feature/your-feature-name
```

### Commit Messages

Write clear, descriptive commit messages:

```
feat: add support for JSON Schema in addition to Avro

- Implement JSON Schema parser
- Add schema validation
- Update documentation

Closes #123
```

**Format:**
```
<type>: <short summary>

<optional body>

<optional footer>
```

**Types:**
- `feat`: New feature
- `fix`: Bug fix
- `docs`: Documentation changes
- `style`: Code style changes (formatting, etc.)
- `refactor`: Code refactoring
- `test`: Adding or updating tests
- `chore`: Maintenance tasks

### Keep Your Fork Updated

```bash
git fetch upstream
git checkout main
git merge upstream/main
```

## Testing

### Run All Tests

```bash
pytest
```

### Run Specific Tests

```bash
pytest tests/test_payload_generator.py
```

### Run with Coverage

```bash
pytest --cov=kafka_mcp --cov-report=html
```

### Manual Testing

Test your changes with a real Kafka cluster if possible:

1. Set up test Kafka environment
2. Configure `.env` with test credentials
3. Run the MCP server: `python -m kafka_mcp.server`
4. Test with Claude Desktop

## Submitting Changes

### Before Submitting

1. **Run security check**:
   ```bash
   ./check_secrets.sh
   ```

2. **Format code** (if using black):
   ```bash
   black src/
   ```

3. **Run linters** (if using ruff):
   ```bash
   ruff check src/
   ```

4. **Run tests**:
   ```bash
   pytest
   ```

5. **Update documentation** if needed

### Create Pull Request

1. **Push to your fork**:
   ```bash
   git push origin feature/your-feature-name
   ```

2. **Open Pull Request** on GitHub

3. **Fill in the PR template** (if available):
   - Description of changes
   - Related issues
   - Testing performed
   - Screenshots (if UI changes)

### PR Guidelines

- Keep PRs focused on a single change
- Include tests for new features
- Update documentation
- Ensure CI passes
- Respond to review comments promptly

## Code Style

### Python Style

- Follow [PEP 8](https://pep8.org/)
- Use type hints where possible
- Maximum line length: 100 characters
- Use descriptive variable names

### Example

```python
from typing import List, Optional

def list_topics(
    timeout: float = 10.0,
    filter_pattern: Optional[str] = None
) -> List[str]:
    """
    List all Kafka topics.

    Args:
        timeout: Operation timeout in seconds
        filter_pattern: Optional regex pattern to filter topics

    Returns:
        List of topic names

    Raises:
        KafkaException: If connection fails
    """
    # Implementation
    pass
```

### Documentation

- Use clear, concise language
- Include code examples
- Keep documentation up to date
- Use markdown formatting

## Security

### Never Commit Sensitive Data

Before committing, ensure:

- [ ] No credentials in code
- [ ] No `.env` file
- [ ] No certificate files
- [ ] No API keys or tokens
- [ ] `.env.example` has placeholders only

### Run Security Check

Always run before committing:

```bash
./check_secrets.sh
```

See [SECURITY.md](SECURITY.md) for more details.

## Project Structure

```
kafka-mcp-server/
├── src/kafka_mcp/          # Main source code
│   ├── server.py           # MCP server
│   ├── kafka_client.py     # Kafka client
│   ├── payload_generator.py # Payload generator
│   ├── auth.py             # Authentication
│   └── config.py           # Configuration
├── tests/                  # Tests
├── docs/                   # Documentation
├── examples/               # Example files
└── ...
```

## Adding New Features

### New MCP Tool

1. Add tool definition in `server.py`:
   ```python
   Tool(
       name="your_tool_name",
       description="Clear description",
       inputSchema={...}
   )
   ```

2. Implement handler in `call_tool()`:
   ```python
   elif name == "your_tool_name":
       # Implementation
       pass
   ```

3. Add tests in `tests/`

4. Update documentation

### New Authentication Method

1. Modify `auth.py`
2. Update `config.py` with new settings
3. Update `.env.example`
4. Document in AUTHENTICATION_GUIDE.md
5. Add tests

## Need Help?

- 📖 Read the [README.md](README.md)
- 🔒 Check [SECURITY.md](SECURITY.md) for security guidelines
- 💬 Open an issue for questions
- 🐛 Report bugs with details and reproduction steps

## License

By contributing, you agree that your contributions will be licensed under the MIT License.

---

Thank you for contributing! 🎉
