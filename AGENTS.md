Guidelines:
* We value elegance, mantainability and simplicity greatly.
* Where possible, prefer declarations to logic.
* Where logic is needed, prefer simple, functional code.
* Strive for self-documenting code but when a code block is not 
  self-explainatory, use a short comment to explain it's purpose.
* Working on documentation and comments, use a simple and clear language. If 
  you can't explain your solution in simple  terms, it's likely that it can be 
  improved. Avoid jargon unless truly needed.
* It's ok to use an informal tone in comments.
* Use inline attribute docstrings for Pydantic model fields. Use
  Google-style docstrings for regular classes and callables, including
  methods on Pydantic models. Private models and helpers may use a one-line
  docstring when the signature makes the parameters clear.
* Keep tests focused. Each test should ideally stress one system behaviour.
* Test serves the double purpose of documentation. Good tests show what a
  function does.
* Target 80 columns width for docstrings and long strings, 120 columns for code.
* Ask before writing any prose in README or other docs files.
* Commit only when asked to, with meaningful subject-body messages.
  Commit messages should stay small (up to one short paragraph).
* When you commit yourself, commit with your agent identity.
* Forget about linting tools, i'll run these myself.