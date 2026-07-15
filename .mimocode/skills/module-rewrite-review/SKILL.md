---
name: module-rewrite-review
description: "Review a user's rewrite of a module against the original source. Compare headers and implementations for typos, logic bugs, missing features, and style issues. Read-only by default — report findings without modifying files."
---

# Module Rewrite Review

Compare a user's rewritten module against the original source code to identify errors, typos, logic bugs, and missing features.

## When to use

- User says "帮我看看我复写的X模块有没有错误"
- User says "检查一下有没有手误"
- User says "帮我看看有没有问题"
- Any request to compare a rewrite against the original

## Inputs

- **Original module path**: `/data/code/spark-rpc-cpp` (the reference project)
- **Rewrite path**: User-specified, typically `/home/cyy/code/myRPC` or `/home/cyy/code/myRPC/src` + `include/`
- **Module name**: e.g., `rpc_client`, `load_balancer`, `codec`, `thread_pool`, `registry`, `serialization`, `rpc_server`, `crypto`

## Procedure

### Step 1: Identify files to compare

For the given module name, find matching files in both projects:

```
Original:  /data/code/spark-rpc-cpp/src/<module>.cpp
           /data/code/spark-rpc-cpp/include/spark_rpc/<module>.h
Rewrite:   <rewrite_path>/src/<module>.cpp
           <rewrite_path>/include/spark_rpc/<module>.h
```

Use Glob to confirm file existence. If files don't exist at expected paths, search with Glob patterns like `**/*<module>*`.

### Step 2: Read original source

Read the original header and source files completely. Note:
- Class declarations and public APIs
- Function signatures (return types, parameter types, const/ref qualifiers)
- Member variables and their types
- Comments documenting intent

### Step 3: Read user's rewrite

Read the user's header and source files completely.

### Step 4: Compare and identify issues

Check for these categories of issues, in priority order:

1. **Typos in identifiers**: Variable names, function names, class names that differ from original (e.g., `MakeHeadbeatFrame` vs `MakeHeartbeatFrame`)
2. **Logic bugs**: Wrong conditions (e.g., `connected_ = true` in disconnect branch), inverted predicates, missing negation
3. **Comment typos**: Chinese comment errors (e.g., `系列化` vs `序列化`)
4. **Missing implementations**: Empty function bodies, stub functions, unimplemented methods
5. **Signature mismatches**: Different parameter types (pointer vs reference), missing const, wrong return type
6. **Missing error handling**: Missing lock_guard, missing null checks, missing edge cases
7. **Style issues**: Inconsistent formatting, extra spaces in `it ->second`

### Step 5: Report findings

Present findings as a structured list:

```
## 发现的问题

### 1. [严重程度] 文件名:行号 - 问题描述
- 原始代码: `...`
- 复写代码: `...`
- 原因: ...

### 2. ...
```

Severity levels:
- **🔴 严重**: Logic bugs that will cause runtime errors
- **🟡 中等**: Typos in identifiers, missing implementations
- **🟢 轻微**: Comment typos, style issues

**Default behavior**: Report only, do NOT modify files. If user explicitly asks to fix, then use Edit.

## Stopping condition

All matching files have been compared and all issues have been reported.

## Example

User: "帮我看看我复写的load_balancer模块有没有错误。/home/cyy/code/myRPC"

Agent workflow:
1. Glob `**/load_balancer*` in both `/data/code/spark-rpc-cpp` and `/home/cyy/code/myRPC`
2. Read original `load_balancer.h` and `load_balancer.cpp`
3. Read rewrite `load_balancer.h` and `load_balancer.cpp`
4. Compare line by line
5. Report: "发现1个问题: 🟡 `RoundRobinLoadBalancer::Select` 缺少 lock_guard 保护 offset_"
