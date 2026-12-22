# Flink CEP reference results

`results.txt` contains match pairs produced by Apache Flink 2.3.1 for the
seeded inputs in `cases.mjs`. The cases cover three stage transitions and six
after-match strategies. Each result row contains the transition and strategy,
case number, and the matching event indices. Match pairs are sorted so the
comparison focuses on which matches each engine produces.

`repeat-results.txt` covers exact repetitions in the first, middle, and last
stages, with three repetition contiguity modes and six skip strategies.

`variable-hashes.json` and `until-hashes.json` hold SHA-256 hashes of the
sorted reference matches for each configuration. The inputs cover optional,
ranged, looping, greedy, and stopped stages. The hash format keeps the fixtures
compact while checking every seeded case. `multi-hashes.json` covers pairs of
quantified stages with overlapping conditions.

To regenerate the results with Java 21 and Maven, run these commands from the
repository root.

```sh
fixture="$PWD/test/fixtures/cep-flink"
work="$(mktemp -d)"
node "$fixture/cases.mjs" events > "$work/events"
mvn -q -f "$fixture/pom.xml" dependency:build-classpath -Dmdep.outputFile="$work/classpath"
classpath="$(cat "$work/classpath")"
javac -cp "$classpath" -d "$work" "$fixture/Reference.java"
java -Xmx1200m -XX:ActiveProcessorCount=4 -Djava.io.tmpdir="$work" \
  --add-opens=java.base/java.lang=ALL-UNNAMED \
  --add-opens=java.base/java.util=ALL-UNNAMED \
  --add-opens=java.base/java.io=ALL-UNNAMED \
  --add-opens=java.base/java.nio=ALL-UNNAMED \
  --add-opens=java.base/sun.nio.ch=ALL-UNNAMED \
  --add-opens=java.base/java.net=ALL-UNNAMED \
  -cp "$work:$classpath" Reference "$work/events" > "$work/output" 2>&1
node "$fixture/cases.mjs" results "$work/output" > "$work/results.txt"
diff -u "$fixture/results.txt" "$work/results.txt"
```

To regenerate the repetition results with the same classpath and work directory,
compile `RepeatReference.java` alongside `Reference.java` and run each shape.

```sh
javac -cp "$classpath" -d "$work" "$fixture/Reference.java" "$fixture/RepeatReference.java"
for shape in first last middle; do
  java -Xmx1200m -XX:ActiveProcessorCount=4 -Djava.io.tmpdir="$work" \
    --add-opens=java.base/java.lang=ALL-UNNAMED \
    --add-opens=java.base/java.util=ALL-UNNAMED \
    --add-opens=java.base/java.io=ALL-UNNAMED \
    --add-opens=java.base/java.nio=ALL-UNNAMED \
    --add-opens=java.base/sun.nio.ch=ALL-UNNAMED \
    --add-opens=java.base/java.net=ALL-UNNAMED \
    -cp "$work:$classpath" RepeatReference "$work/events" "$shape" >> "$work/repeats" 2>&1
done
node "$fixture/cases.mjs" results "$work/repeats" > "$work/repeat-results.txt"
diff -u "$fixture/repeat-results.txt" "$work/repeat-results.txt"
```

To regenerate the variable-length and stop-condition hashes, use the same
class path and JVM options.

```sh
javac -cp "$work:$classpath" -d "$work" "$fixture/VariableReference.java" "$fixture/UntilReference.java"
for reference in VariableReference UntilReference; do
  for shape in first last middle; do
    java -Xmx1200m -XX:ActiveProcessorCount=4 -Djava.io.tmpdir="$work" \
      --add-opens=java.base/java.lang=ALL-UNNAMED \
      --add-opens=java.base/java.util=ALL-UNNAMED \
      --add-opens=java.base/java.io=ALL-UNNAMED \
      --add-opens=java.base/java.nio=ALL-UNNAMED \
      --add-opens=java.base/sun.nio.ch=ALL-UNNAMED \
      --add-opens=java.base/java.net=ALL-UNNAMED \
      -cp "$work:$classpath" "$reference" "$work/events" "$shape" >> "$work/$reference" 2>&1
  done
  node "$fixture/cases.mjs" results "$work/$reference" > "$work/$reference.txt"
done
node "$fixture/cases.mjs" hashes "$work/VariableReference.txt" > "$work/variable-hashes.json"
node "$fixture/cases.mjs" hashes "$work/UntilReference.txt" until > "$work/until-hashes.json"
diff -u "$fixture/variable-hashes.json" "$work/variable-hashes.json"
diff -u "$fixture/until-hashes.json" "$work/until-hashes.json"
```

To regenerate the multiple-stage hashes, compile the same reference classes
alongside `MultiReference.java` and run each first-stage quantifier.

```sh
javac -cp "$work:$classpath" -d "$work" "$fixture/MultiReference.java"
for mode in optional range loop greedy strict any; do
  java -Xmx1200m -XX:ActiveProcessorCount=4 -Djava.io.tmpdir="$work" \
    --add-opens=java.base/java.lang=ALL-UNNAMED \
    --add-opens=java.base/java.util=ALL-UNNAMED \
    --add-opens=java.base/java.io=ALL-UNNAMED \
    --add-opens=java.base/java.nio=ALL-UNNAMED \
    --add-opens=java.base/sun.nio.ch=ALL-UNNAMED \
    --add-opens=java.base/java.net=ALL-UNNAMED \
    -cp "$work:$classpath" MultiReference "$work/events" "$mode" >> "$work/multi-output" 2>&1
done
node "$fixture/cases.mjs" results "$work/multi-output" > "$work/multi-results.txt"
node "$fixture/cases.mjs" hashes "$work/multi-results.txt" multi > "$work/multi-hashes.json"
diff -u "$fixture/multi-hashes.json" "$work/multi-hashes.json"
```

The normal test suite reads the saved results and runs with Node.js alone.

To regenerate the negative-pattern hashes, use the same class path and work
directory from the first example. Run the reference in batches to keep
the local cluster size manageable.

```sh
javac -cp "$work:$classpath" -d "$work" "$fixture/NegativeReference.java"
for batch in 0 1 2; do
  shapes=$(node --input-type=module -e '
    import { negativeShapes } from "./test/fixtures/cep-flink/cases.mjs";
    const batch = Number(process.argv[1]);
    process.stdout.write(negativeShapes.slice(batch * 17, (batch + 1) * 17).join(","));
  ' "$batch")
  java -Xmx1500m -XX:ActiveProcessorCount=4 -Djava.io.tmpdir="$work" \
    --add-opens=java.base/java.lang=ALL-UNNAMED \
    --add-opens=java.base/java.util=ALL-UNNAMED \
    --add-opens=java.base/java.io=ALL-UNNAMED \
    --add-opens=java.base/java.nio=ALL-UNNAMED \
    --add-opens=java.base/sun.nio.ch=ALL-UNNAMED \
    --add-opens=java.base/java.net=ALL-UNNAMED \
    -cp "$work:$classpath" NegativeReference "$work/events" "$shapes" >> "$work/negative-output" 2>&1
done
node "$fixture/cases.mjs" results "$work/negative-output" > "$work/negative-results.txt"
node "$fixture/cases.mjs" hashes "$work/negative-results.txt" negative > "$work/negative-hashes.json"
diff -u "$fixture/negative-hashes.json" "$work/negative-hashes.json"
```

To regenerate the timed-out partial-match hashes, compile `TimeoutReference.java`
alongside `Reference.java` and run the timeout shapes.

```sh
javac -cp "$work:$classpath" -d "$work" "$fixture/Reference.java" "$fixture/TimeoutReference.java"
shapes=$(node --input-type=module -e '
  import { timeoutShapes } from "./test/fixtures/cep-flink/cases.mjs";
  process.stdout.write(timeoutShapes.join(","));
')
for scale in 1 4; do
  for skips in none,next,past first,last,start; do
    java -Xmx1500m -XX:ActiveProcessorCount=4 -Djava.io.tmpdir="$work" \
      --add-opens=java.base/java.lang=ALL-UNNAMED \
      --add-opens=java.base/java.util=ALL-UNNAMED \
      --add-opens=java.base/java.io=ALL-UNNAMED \
      --add-opens=java.base/java.nio=ALL-UNNAMED \
      --add-opens=java.base/sun.nio.ch=ALL-UNNAMED \
      --add-opens=java.base/java.net=ALL-UNNAMED \
      -cp "$work:$classpath" TimeoutReference "$work/events" "$shapes" "$skips" "$scale" >> "$work/timeout-output-$scale" 2>&1
  done
  node "$fixture/cases.mjs" results "$work/timeout-output-$scale" > "$work/timeout-results-$scale.txt"
  node "$fixture/cases.mjs" hashes "$work/timeout-results-$scale.txt" timeout > "$work/timeout-hashes-$scale.json"
done
diff -u "$fixture/timeout-hashes.json" "$work/timeout-hashes-1.json"
diff -u "$fixture/timeout-spread-hashes.json" "$work/timeout-hashes-4.json"
```
