import java.nio.file.*;
import java.time.Duration;
import java.util.*;
import java.util.stream.Collectors;
import org.apache.flink.api.common.typeinfo.Types;
import org.apache.flink.api.common.eventtime.WatermarkStrategy;
import org.apache.flink.cep.CEP;
import org.apache.flink.cep.PatternSelectFunction;
import org.apache.flink.cep.pattern.Pattern;
import org.apache.flink.cep.pattern.conditions.SimpleCondition;
import org.apache.flink.cep.nfa.aftermatch.AfterMatchSkipStrategy;
import org.apache.flink.streaming.api.datastream.DataStream;
import org.apache.flink.streaming.api.environment.StreamExecutionEnvironment;
import org.apache.flink.util.CloseableIterator;

public class VariableReference {
  static class B extends SimpleCondition<String> {
    public boolean filter(String s) { return Reference.fields(s)[2].equals("b"); }
  }
  static class Select implements PatternSelectFunction<String,String> {
    final String label;
    Select(String label) { this.label = label; }
    public String select(Map<String,List<String>> match) {
      var parts = new ArrayList<String>();
      String first = null;
      for (String name : List.of("start", "middle", "end")) if (match.containsKey(name)) {
        if (first == null) first = match.get(name).get(0);
        parts.add(name + "=" + match.get(name).stream().map(s -> Reference.fields(s)[1]).collect(Collectors.joining(",")));
      }
      return label + "|" + Reference.fields(first)[0] + "|" + String.join(";", parts);
    }
  }
  static Pattern<String,?> quantify(Pattern<String,?> p, String mode) {
    return switch(mode) {
      case "optional" -> p.optional();
      case "range" -> p.times(1,3);
      case "loop" -> p.oneOrMore();
      case "greedy" -> p.oneOrMore().greedy();
      case "strict" -> p.oneOrMore().consecutive();
      case "any" -> p.oneOrMore().allowCombinations();
      default -> throw new IllegalArgumentException(mode);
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
    for (String mode : List.of("optional", "range", "loop", "greedy", "strict", "any")) {
      for (String skip : List.of("none", "next", "past", "first", "last", "start")) {
        String repeated = shape.equals("first") ? "start" : shape.equals("last") ? "end" : "middle";
        var first = Pattern.<String>begin("start", RepeatReference.strategy(skip, repeated)).where(new Reference.Start());
        Pattern<String,?> pattern;
        if (shape.equals("first")) {
          quantify(first, mode);
          pattern = first.followedByAny("end").where(new B());
        } else if (shape.equals("last")) {
          pattern = quantify(first.followedBy("end").where(new B()), mode);
        } else {
          var middle = quantify(first.followedByAny("middle").where(new B()), mode);
          pattern = middle.followedBy("end").where(new B());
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
