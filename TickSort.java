import java.io.*;
import java.math.BigDecimal;
import java.time.LocalTime;
import org.apache.hadoop.conf.Configuration;
import org.apache.hadoop.fs.Path;
import org.apache.hadoop.io.*;
import org.apache.hadoop.mapreduce.*;
import org.apache.hadoop.mapreduce.lib.input.FileInputFormat;
import org.apache.hadoop.mapreduce.lib.output.FileOutputFormat;

public class TickSort {

  /** Composite key: natural key = symbol, secondary = time, tie-break = file offset. */
  public static class TickKey implements WritableComparable<TickKey> {
    String symbol = ""; int time; long seq;
    public void write(DataOutput o) throws IOException { o.writeUTF(symbol); o.writeInt(time); o.writeLong(seq); }
    public void readFields(DataInput i) throws IOException { symbol = i.readUTF(); time = i.readInt(); seq = i.readLong(); }
    public int compareTo(TickKey k) {
      int c = symbol.compareTo(k.symbol);
      if (c == 0) c = Integer.compare(time, k.time);
      return c != 0 ? c : Long.compare(seq, k.seq);
    }
    @Override public int hashCode() { return symbol.hashCode(); }
    @Override public boolean equals(Object o) { return o instanceof TickKey && compareTo((TickKey) o) == 0; }
  }

  /** Value: price kept in paise (long) to avoid floating-point drift. */
  public static class Tick implements Writable {
    long paise, qty;
    public void write(DataOutput o) throws IOException { o.writeLong(paise); o.writeLong(qty); }
    public void readFields(DataInput i) throws IOException { paise = i.readLong(); qty = i.readLong(); }
  }

  public static class TickMapper extends Mapper<LongWritable, Text, TickKey, Tick> {
    private final TickKey key = new TickKey();
    private final Tick tick = new Tick();
    @Override protected void map(LongWritable off, Text line, Context ctx) throws IOException, InterruptedException {
      String[] f = line.toString().split(",");
      try {
        key.symbol = f[0].trim();
        key.time = LocalTime.parse(f[1].trim()).toSecondOfDay();
        key.seq = off.get();
        tick.paise = new BigDecimal(f[2].trim()).movePointRight(2).longValueExact();
        tick.qty = Long.parseLong(f[3].trim());
        if (key.symbol.isEmpty() || tick.paise <= 0 || tick.qty <= 0) throw new IllegalArgumentException();
      } catch (RuntimeException e) {          // header or malformed line
        ctx.getCounter("Ticks", "REJECTED").increment(1);
        return;
      }
      ctx.write(key, tick);
    }
  }

  public static class SymbolPartitioner extends Partitioner<TickKey, Tick> {
    @Override public int getPartition(TickKey k, Tick v, int n) {
      return (k.symbol.hashCode() & Integer.MAX_VALUE) % n;
    }
  }

  public static class SymbolGrouping extends WritableComparator {
    public SymbolGrouping() { super(TickKey.class, true); }
    @SuppressWarnings("rawtypes")
    @Override public int compare(WritableComparable a, WritableComparable b) {
      return ((TickKey) a).symbol.compareTo(((TickKey) b).symbol);
    }
  }

  /** One call per symbol, ticks already in time order: O(n) time, O(1) memory. */
  public static class TickReducer extends Reducer<TickKey, Tick, Text, Text> {
    @Override protected void reduce(TickKey k, Iterable<Tick> ticks, Context ctx) throws IOException, InterruptedException {
      long open = 0, close = 0, high = 0, low = Long.MAX_VALUE, volume = 0;
      double value = 0;
      for (Tick t : ticks) {
        if (volume == 0) open = t.paise;
        close = t.paise;
        high = Math.max(high, t.paise);
        low = Math.min(low, t.paise);
        value += (double) t.paise * t.qty;
        volume += t.qty;
      }
      ctx.write(new Text(k.symbol), new Text(String.format(
          "open=%.2f high=%.2f low=%.2f close=%.2f change=%.2f%% volume=%d vwap=%.2f",
          open / 100.0, high / 100.0, low / 100.0, close / 100.0,
          (close - open) * 100.0 / open, volume, value / volume / 100.0)));
    }
  }

  public static void main(String[] args) throws Exception {
    Job job = Job.getInstance(new Configuration(), "Tick Secondary Sort");
    job.setJarByClass(TickSort.class);
    job.setMapperClass(TickMapper.class);
    job.setPartitionerClass(SymbolPartitioner.class);
    job.setGroupingComparatorClass(SymbolGrouping.class);
    job.setReducerClass(TickReducer.class);
    job.setNumReduceTasks(args.length > 2 ? Integer.parseInt(args[2]) : 2);
    job.setMapOutputKeyClass(TickKey.class);
    job.setMapOutputValueClass(Tick.class);
    job.setOutputKeyClass(Text.class);
    job.setOutputValueClass(Text.class);
    FileInputFormat.addInputPath(job, new Path(args[0]));
    FileOutputFormat.setOutputPath(job, new Path(args[1]));
    System.exit(job.waitForCompletion(true) ? 0 : 1);
  }
}
