import java.nio.file.*;
import java.time.Duration;
import java.util.*;
import java.util.stream.Collectors;
import org.apache.flink.api.common.eventtime.WatermarkStrategy;
import org.apache.flink.api.common.typeinfo.Types;
import org.apache.flink.cep.CEP;
import org.apache.flink.cep.functions.PatternProcessFunction;
import org.apache.flink.cep.functions.TimedOutPartialMatchHandler;
import org.apache.flink.cep.nfa.aftermatch.AfterMatchSkipStrategy;
import org.apache.flink.cep.pattern.Pattern;
import org.apache.flink.cep.pattern.conditions.SimpleCondition;
import org.apache.flink.streaming.api.datastream.DataStream;
import org.apache.flink.streaming.api.environment.StreamExecutionEnvironment;
import org.apache.flink.util.CloseableIterator;
import org.apache.flink.util.Collector;
import org.apache.flink.util.OutputTag;

public class TimeoutReference {
  static final OutputTag<String> TAG = new OutputTag<>("timeout", Types.STRING);

  static class Kind extends SimpleCondition<String> {
    final String kind;
    Kind(String kind) { this.kind = kind; }
    public boolean filter(String value) { return Reference.fields(value)[2].equals(kind); }
  }

  static class Handler extends PatternProcessFunction<String, String>
      implements TimedOutPartialMatchHandler<String> {
    final String label;
    Handler(String label) { this.label = label; }
    public void processMatch(Map<String, List<String>> match, Context context, Collector<String> out) {}
    public void processTimedOutMatch(Map<String, List<String>> match, Context context) {
      int id = Integer.parseInt(Reference.fields(match.get("start").get(0))[0]);
      var parts = new ArrayList<String>();
      for (String name : List.of("start", "middle", "end")) {
        if (match.containsKey(name)) {
          parts.add(name + "=" + match.get(name).stream()
              .map(value -> Reference.fields(value)[1]).collect(Collectors.joining(",")));
        }
      }
      context.output(TAG, label + "|" + id + "|" + (context.timestamp() - id * 100)
          + ":" + String.join(";", parts));
    }
  }

  static Pattern<String, ?> build(String shape, String skip) {
    String stage = shape.equals("nf-repeat") ? "middle" : shape.endsWith("tail") ? "start" : "end";
    var strategy = switch (skip) {
      case "first" -> AfterMatchSkipStrategy.skipToFirst(stage);
      case "last" -> AfterMatchSkipStrategy.skipToLast(stage);
      default -> Reference.strategy(skip);
    };
    var start = Pattern.<String>begin("start", strategy).where(new Kind("a"));
    var b = new Kind("b");
    var n = new Kind("n");
    return switch (shape) {
      case "follow" -> start.followedBy("end").where(b);
      case "any" -> start.followedByAny("end").where(b);
      case "next" -> start.next("end").where(b);
      case "three" -> start.followedBy("middle").where(b).followedBy("end").where(n);
      case "three-any" -> start.followedByAny("middle").where(b).followedByAny("end").where(n);
      case "optional" -> start.followedByAny("middle").where(b).optional().followedByAny("end").where(n);
      case "repeat" -> start.followedByAny("middle").where(b).times(2, 4).followedByAny("end").where(n);
      case "loop" -> start.followedByAny("middle").where(b).oneOrMore().followedByAny("end").where(n);
      case "greedy" -> start.followedByAny("middle").where(b).oneOrMore().greedy().followedByAny("end").where(n);
      case "nf" -> start.notFollowedBy("no").where(n).followedByAny("end").where(b);
      case "nx" -> start.notNext("no").where(n).followedByAny("end").where(b);
      case "nf-tail" -> start.notFollowedBy("no").where(n);
      case "nx-tail" -> start.notNext("no").where(n);
      case "nf-repeat" -> start.followedByAny("middle").where(b).times(2, 4).notFollowedBy("no").where(n);
      default -> throw new IllegalArgumentException(shape);
    };
  }

  public static void main(String[] args) throws Exception {
    var env = StreamExecutionEnvironment.createLocalEnvironment(1);
    env.setParallelism(1);
    int timeScale = args.length > 3 ? Integer.parseInt(args[3]) : 1;
    var input = env.fromData(Files.readAllLines(Path.of(args[0])), Types.STRING)
        .assignTimestampsAndWatermarks(WatermarkStrategy.<String>noWatermarks()
            .withTimestampAssigner((value, ignored) -> Long.parseLong(Reference.fields(value)[0]) * 100
                + Long.parseLong(Reference.fields(value)[1]) * timeScale));
    DataStream<String> all = null;
    for (String shape : args[1].split(",")) for (String skip : args[2].split(",")) {
      var branch = CEP.pattern(input.keyBy(value -> Reference.fields(value)[0]),
              build(shape, skip).within(Duration.ofMillis(20)))
          .process(new Handler(shape + "/" + skip), Types.STRING).getSideOutput(TAG);
      all = all == null ? branch : all.union(branch);
    }
    try (CloseableIterator<String> results = all.executeAndCollect()) {
      while (results.hasNext()) System.out.println("REF|" + results.next());
    }
  }
}
