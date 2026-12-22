import java.nio.file.*;
import java.time.Duration;
import java.util.*;
import java.util.stream.Collectors;
import org.apache.flink.api.common.typeinfo.Types;
import org.apache.flink.api.common.eventtime.WatermarkStrategy;
import org.apache.flink.cep.CEP;
import org.apache.flink.cep.PatternSelectFunction;
import org.apache.flink.cep.pattern.Pattern;
import org.apache.flink.cep.nfa.aftermatch.AfterMatchSkipStrategy;
import org.apache.flink.streaming.api.datastream.DataStream;
import org.apache.flink.streaming.api.environment.StreamExecutionEnvironment;
import org.apache.flink.util.CloseableIterator;

public class RepeatReference {
  static class Select implements PatternSelectFunction<String,String> {
    final String label;
    Select(String label) { this.label = label; }
    public String select(Map<String,List<String>> match) {
      var names = List.of("start", "middle", "end");
      var parts = new ArrayList<String>();
      for (String name : names) if (match.containsKey(name)) {
        parts.add(match.get(name).stream().map(s -> Reference.fields(s)[1]).collect(Collectors.joining(",")));
      }
      return label + "|" + Reference.fields(match.get("start").get(0))[0] + "|" + String.join(";", parts);
    }
  }
  static AfterMatchSkipStrategy strategy(String skip, String repeated) {
    return switch (skip) {
      case "none" -> AfterMatchSkipStrategy.noSkip();
      case "next" -> AfterMatchSkipStrategy.skipToNext();
      case "past" -> AfterMatchSkipStrategy.skipPastLastEvent();
      case "first" -> AfterMatchSkipStrategy.skipToFirst(repeated);
      case "last" -> AfterMatchSkipStrategy.skipToLast(repeated);
      case "start" -> AfterMatchSkipStrategy.skipToFirst("start");
      default -> throw new IllegalArgumentException(skip);
    };
  }
  static Pattern<String,?> loop(Pattern<String,?> pattern, String mode) {
    return switch (mode) {
      case "strict" -> pattern.consecutive();
      case "any" -> pattern.allowCombinations();
      default -> pattern;
    };
  }
  public static void main(String[] args) throws Exception {
    String shape = args[1];
    var env = StreamExecutionEnvironment.createLocalEnvironment(1);
    env.setParallelism(1);
    var input = env.fromData(Files.readAllLines(Path.of(args[0])), Types.STRING)
      .assignTimestampsAndWatermarks(WatermarkStrategy.<String>noWatermarks()
        .withTimestampAssigner((s, ignored) -> Long.parseLong(Reference.fields(s)[0])*100 + Long.parseLong(Reference.fields(s)[1])));
    DataStream<String> all = null;
    for (String mode : List.of("default", "strict", "any")) {
      for (String skip : List.of("none", "next", "past", "first", "last", "start")) {
        String repeated = shape.equals("first") ? "start" : shape.equals("last") ? "end" : "middle";
        var first = Pattern.<String>begin("start", strategy(skip, repeated)).where(new Reference.Start());
        Pattern<String,?> pattern;
        if (shape.equals("first")) {
          loop(first.times(2), mode);
          pattern = first.followedByAny("end").where(new Reference.End());
        } else if (shape.equals("last")) {
          var end = first.followedBy("end").where(new Reference.End()).times(2);
          pattern = loop(end, mode);
        } else {
          var middle = first.followedByAny("middle").where(new Reference.End()).times(2);
          loop(middle, mode);
          pattern = middle.followedBy("end").where(new Reference.End());
        }
        pattern.within(Duration.ofMillis(20));
        var branch = CEP.pattern(input.keyBy(s -> Reference.fields(s)[0]), pattern)
          .select(new Select(shape + "/" + mode + "/" + skip), Types.STRING);
        all = all == null ? branch : all.union(branch);
      }
    }
    try (CloseableIterator<String> results = all.executeAndCollect()) {
      while (results.hasNext()) System.out.println("REF|" + results.next());
    }
  }
}
