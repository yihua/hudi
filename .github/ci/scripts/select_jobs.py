#!/usr/bin/env python3
#
#  Licensed to the Apache Software Foundation (ASF) under one
#  or more contributor license agreements.  See the NOTICE file
#  distributed with this work for additional information
#  regarding copyright ownership.  The ASF licenses this file
#  to you under the Apache License, Version 2.0 (the
#  "License"); you may not use this file except in compliance
#  with the License.  You may obtain a copy of the License at
#
#      http://www.apache.org/licenses/LICENSE-2.0
#
#  Unless required by applicable law or agreed to in writing, software
#  distributed under the License is distributed on an "AS IS" BASIS,
#  WITHOUT WARRANTIES OR CONDITIONS OF ANY KIND, either express or implied.
#  See the License for the specific language governing permissions and
#  limitations under the License.
#
"""Selects the Java CI (bot.yml) test jobs a change can affect.

Reads the changed paths, one per line, on stdin. Prints on the first line the ids of the test jobs
the change cannot affect, space-separated with a leading and trailing space so that a caller can
test membership of ' <job id> ', and on the second line the reason.

Docs and images, the paths the push filter of bot.yml ignores, affect no job, and neither do the
files under .github that the test jobs do not use. A change of nothing else skips every job. Every
other changed path belongs to the deepest directory holding a pom.xml. The affected modules are
those modules and every module that depends on one of them, directly or transitively, through any
dependency of any profile, the parent poms included. A test job is skipped only when none of the
modules it tests is affected. A changed path outside every module but the root (the root pom,
bot.yml, the actions it uses, this script, scripts, docker, ...) runs every job.

Usage: select_jobs.py <repository root> < changed-paths
"""

import os
import re
import sys
import xml.etree.ElementTree as ET

# The modules each test job of bot.yml tests. A job missing here always runs.
# test-fork-ci-status.cjs checks that every test job of bot.yml has an entry.
SPARK_JDK17 = ['hudi-common', 'hudi-spark-datasource/hudi-spark', 'hudi-spark-datasource/hudi-spark-common',
               'hudi-spark-datasource/hudi-spark4.2.x']
JOB_MODULES = {
    'test-spark-client-and-hadoop-common': ['hudi-hadoop-common', 'hudi-client/hudi-spark-client', 'hudi-cli'],
    'test-utilities-streamer': ['hudi-utilities'],
    'test-utilities-rest-hadoop-mr-java-client': ['hudi-utilities', 'hudi-hadoop-mr', 'hudi-client/hudi-java-client'],
    # The default reactor with OTHER_MODULES_PROFILES, but OTHER_MODULES_EXCLUDED and the bundles.
    'test-common-and-other-modules': None,
    'test-spark-java17-ut-functional': SPARK_JDK17,
    'test-spark-java17-ut-other': SPARK_JDK17 + ['hudi-examples/hudi-examples-spark'],
    'test-spark-java17-ut-fat-and-ftc': SPARK_JDK17,
    'test-spark-java17-fta': SPARK_JDK17,
    'test-spark-java17-ftb': SPARK_JDK17,
    'test-spark-java17-scala-dml-1': SPARK_JDK17,
    # The SDP tests of dml-2 and other-2 build the Spark 4.1 bundle and run hudi-integ-test/spark-pipelines.
    'test-spark-java17-scala-dml-2': SPARK_JDK17 + ['hudi-spark-datasource/hudi-spark4.1.x', 'packaging/hudi-spark-bundle',
                                                    'hudi-integ-test'],
    'test-spark-java17-scala-other-1': SPARK_JDK17,
    'test-spark-java17-scala-other-2': SPARK_JDK17 + ['hudi-spark-datasource/hudi-spark4.1.x', 'packaging/hudi-spark-bundle',
                                                      'hudi-integ-test'],
    'test-flink-1': ['hudi-flink-datasource/hudi-flink', 'hudi-examples/hudi-examples-flink'],
    'test-flink-2': ['hudi-flink-datasource/hudi-flink', 'hudi-examples/hudi-examples-flink'],
    # Its scala-2.12 entries package the whole reactor with -DdeployArtifacts=true, which enables the
    # hudi-platform-service and integration-tests profiles; the examples and docker modules build nowhere else.
    'validate-bundles': ['packaging/*', 'hudi-examples/*', 'hudi-platform-service/*', 'hudi-integ-test', 'docker/hoodie/*'],
    'validate-bundle-spark4': ['packaging/*'],
    'integration-tests': ['hudi-cli', 'hudi-integ-test', 'hudi-aws', 'hudi-azure', 'packaging/hudi-gcp-bundle',
                          'packaging/hudi-integ-test-bundle'],
}
# The modules of the default reactor that test-common-and-other-modules tests neither in its unit
# nor in its functional test step: the exclusions its UT_MODULES and FT_MODULES in bot.yml share.
# test-fork-ci-status.cjs checks the two match.
OTHER_MODULES_EXCLUDED = [
    'hudi-client/hudi-spark-client', 'hudi-cli', 'hudi-examples', 'hudi-examples/hudi-examples-common',
    'hudi-examples/hudi-examples-flink', 'hudi-examples/hudi-examples-java', 'hudi-examples/hudi-examples-k8s',
    'hudi-examples/hudi-examples-spark', 'hudi-spark-datasource/hudi-spark', 'hudi-utilities',
]
# The paths the push filter of bot.yml ignores: files with these extensions anywhere, and these files
# at the root. test-fork-ci-status.cjs checks that they match.
DOCS_EXTENSIONS = ('.bmp', '.gif', '.jpg', '.jpeg', '.md', '.pdf', '.png', '.svg')
DOCS_ROOT_FILES = ('.gitignore',)
# The files under .github that the test jobs use. Any other file there affects no test job.
CI_FILES = ('.github/workflows/bot.yml', '.github/ci/scripts/select_jobs.py')
CI_DIRECTORIES = ('.github/actions/',)
# The profiles whose modules test-common-and-other-modules adds to the default reactor: the Spark and
# Flink profiles of its matrix, and hudi-platform-service, which its build step enables.
# test-fork-ci-status.cjs checks them against the job.
OTHER_MODULES_PROFILES = ['spark3.5', 'flink2.3', 'hudi-platform-service']
HUDI_GROUPS = {'org.apache.hudi', '${project.groupId}', '${project.parent.groupId}'}
NS = re.compile(r'^\{[^}]*\}')
PROPERTY = re.compile(r'\$\{([^}]+)\}')


def local(tag):
    return NS.sub('', tag)


def child(element, name):
    for item in element:
        if local(item.tag) == name:
            return item
    return None


def child_text(element, name):
    item = child(element, name)
    return '' if item is None else (item.text or '').strip()


def artifact(name):
    # hudi-spark_${scala.binary.version} and hudi-spark_2.12 name the same module.
    return re.sub(r'_(\$\{scala\.binary\.version\}|2\.1[0-9])$', '', name)


def expand(name, properties):
    """Returns every value of name under the values its properties take in any pom and profile."""
    names, done = {name}, set()
    while names:
        current = names.pop()
        match = PROPERTY.search(current)
        if not match or match.group(1) not in properties:
            done.add(current)
            continue
        for value in properties[match.group(1)]:
            names.add(current[:match.start()] + value + current[match.end():])
    return {artifact(item) for item in done}


def read_poms(root):
    poms = {}
    for directory, dirs, files in os.walk(root):
        dirs[:] = [d for d in dirs if d not in ('target', 'node_modules', '.git')]
        if 'pom.xml' in files:
            relative = os.path.relpath(directory, root).replace(os.sep, '/')
            poms['' if relative == '.' else relative] = ET.parse(os.path.join(directory, 'pom.xml')).getroot()
    return poms


def read_modules(root):
    """Maps each module directory, relative to root, to its artifact ids, hudi dependencies and parent.

    An artifact id or dependency written with a property, such as ${hudi.spark.module}, stands for
    every value the property takes in any pom or profile. A hudi dependency left with a property no
    pom defines, or naming no module, makes the module depend on every module.
    """
    poms = read_poms(root)
    properties = {}
    for tree in poms.values():
        for element in tree.iter():
            if local(element.tag) == 'properties':
                for item in element:
                    if isinstance(item.tag, str):
                        properties.setdefault(local(item.tag), set()).add((item.text or '').strip())
    modules = {}
    for directory, tree in poms.items():
        parent = child(tree, 'parent')
        # Entries of a dependencyManagement section are versions, not dependencies.
        managed = {id(dependency) for management in tree.iter() if local(management.tag) == 'dependencyManagement'
                   for dependency in management.iter()}
        dependencies = set()
        for element in tree.iter():
            if local(element.tag) == 'dependency' and id(element) not in managed \
                    and child_text(element, 'groupId') in HUDI_GROUPS:
                dependencies.add(child_text(element, 'artifactId'))
        modules[directory] = {
            'artifacts': expand(child_text(tree, 'artifactId'), properties),
            'dependencies': dependencies,
            'parent': '' if parent is None else child_text(parent, 'artifactId'),
            'properties': properties,
        }
    return modules


def module_of(path, modules):
    directory = os.path.dirname(path)
    while directory and directory not in modules:
        directory = os.path.dirname(directory)
    return directory


def affected_modules(changed_modules, modules):
    by_artifact = {}
    for directory, info in modules.items():
        for name in info['artifacts']:
            by_artifact.setdefault(name, set()).add(directory)
    dependents = {directory: set() for directory in modules}
    for directory, info in modules.items():
        # A module depends on its parent pom, and on what that pom declares.
        for dependency in info['dependencies'] | ({info['parent']} if info['parent'] else set()):
            targets = set()
            for name in expand(dependency, info['properties']):
                targets |= by_artifact.get(name, set())
            if not targets and dependency != info['parent']:
                targets = set(modules)
            for target in targets - {directory}:
                dependents[target].add(directory)
    affected, pending = set(), list(changed_modules)
    while pending:
        directory = pending.pop()
        if directory not in affected:
            affected.add(directory)
            pending.extend(dependents[directory])
    return affected


def reactor_modules(root, profiles):
    """The modules of the default reactor of the root pom with the given profiles, submodules included."""
    tree = ET.parse(os.path.join(root, 'pom.xml')).getroot()
    blocks = [child(tree, 'modules')]
    for profile in tree.iter():
        if local(profile.tag) == 'profile' and child_text(profile, 'id') in profiles:
            blocks.append(child(profile, 'modules'))
    pending = [item.text.strip() for block in blocks if block is not None for item in block]
    result = set()
    while pending:
        module = pending.pop()
        result.add(module)
        path = os.path.join(root, module, 'pom.xml')
        if os.path.exists(path):
            block = child(ET.parse(path).getroot(), 'modules')
            if block is not None:
                pending.extend(module + '/' + item.text.strip() for item in block)
    return result


def tested(job, root, modules):
    patterns = JOB_MODULES[job]
    if patterns is None:
        return (reactor_modules(root, OTHER_MODULES_PROFILES) - set(OTHER_MODULES_EXCLUDED)
                - {m for m in modules if m.startswith('packaging/')})
    result = set()
    for pattern in patterns:
        if pattern.endswith('/*'):
            result |= {m for m in modules if m.startswith(pattern[:-1])}
        else:
            result.add(pattern)
    return result


def affects_no_job(path):
    if path in DOCS_ROOT_FILES or path.endswith(DOCS_EXTENSIONS):
        return True
    return path.startswith('.github/') and path not in CI_FILES and not path.startswith(CI_DIRECTORIES)


def select(root, paths):
    """Returns (skipped job ids, reason) for the changed paths."""
    paths = [p for p in paths if p and not affects_no_job(p)]
    if not paths:
        return sorted(JOB_MODULES), 'only docs, images or .github files the test jobs do not use changed'
    modules = read_modules(root)
    changed = set()
    for path in paths:
        module = module_of(path, modules)
        if module == '':
            return [], 'changes outside the modules: ' + path
        changed.add(module)
    affected = affected_modules(changed, modules)
    skipped = sorted(job for job in JOB_MODULES if not (tested(job, root, modules) & affected))
    return skipped, 'changed modules: ' + ', '.join(sorted(changed))


def main():
    skipped, reason = select(sys.argv[1], sys.stdin.read().splitlines())
    print(' ' + ' '.join(skipped) + ' ' if skipped else '')
    print(reason)


if __name__ == '__main__':
    main()
