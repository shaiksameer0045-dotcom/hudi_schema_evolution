# Contributing to Hudi Schema Evolution Example

Thank you for your interest in contributing to this Apache Hudi schema evolution example!

## How to Contribute

### Extending the Example

If you'd like to add new schema evolution scenarios:

1. **Add New Test Cases**: Modify `schema_evolution_test.py` to include additional scenarios
   - Column deletion (with schema-on-read)
   - Column renaming
   - Nested schema changes
   - Complex type evolution (arrays, maps, structs)

2. **Test Thoroughly**: Always run the full test suite
   ```bash
   docker-compose up --build
   ```

3. **Update Documentation**: Ensure README.md reflects your changes

### Code Style

- Follow PEP 8 for Python code
- Add comprehensive docstrings for all functions
- Include inline comments for complex logic
- Keep the Apache license header

### Testing Checklist

Before submitting changes, verify:
- [ ] Docker build succeeds
- [ ] All schema evolution scenarios pass
- [ ] Output is clear and informative
- [ ] Documentation is updated
- [ ] No sensitive data in examples

## Reporting Issues

If you find bugs or have suggestions:
1. Check existing issues first
2. Provide clear reproduction steps
3. Include Docker and OS version information

## Questions?

For questions about Apache Hudi, visit:
- [Hudi Slack Channel](https://join.slack.com/t/apache-hudi/shared_invite/...)
- [Hudi Mailing List](https://hudi.apache.org/community)
