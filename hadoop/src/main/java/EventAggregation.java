import java.io.IOException;
import java.math.BigDecimal;
import java.time.Instant;
import java.time.format.DateTimeParseException;

import org.apache.hadoop.conf.Configuration;
import org.apache.hadoop.fs.Path;
import org.apache.hadoop.io.LongWritable;
import org.apache.hadoop.io.Text;
import org.apache.hadoop.mapreduce.Job;
import org.apache.hadoop.mapreduce.Mapper;
import org.apache.hadoop.mapreduce.Reducer;
import org.apache.hadoop.mapreduce.lib.input.FileInputFormat;
import org.apache.hadoop.mapreduce.lib.output.FileOutputFormat;

public class EventAggregation {

    public enum Counters {
        BROKEN_LINES
    }

    public static class EventMapper
            extends Mapper<LongWritable, Text, Text, Text> {

        @Override
        public void map(LongWritable key, Text value, Context context)
                throws IOException, InterruptedException {

            String[] fields = value.toString().split(",", -1);

            try {
                if (fields.length != 5 || fields[2].isEmpty()) {
                    throw new IllegalArgumentException();
                }

                Long.parseLong(fields[0]);
                Long.parseLong(fields[1]);
                Instant.parse(fields[3]);

                BigDecimal amount = new BigDecimal(fields[4]);

                context.write(
                        new Text(fields[2]),
                        new Text("1\t" + amount.toPlainString())
                );

            } catch (IllegalArgumentException | DateTimeParseException e) {
                context.getCounter(Counters.BROKEN_LINES).increment(1);
            }
        }
    }

    public static class EventReducer
            extends Reducer<Text, Text, Text, Text> {

        @Override
        public void reduce(Text key, Iterable<Text> values, Context context)
                throws IOException, InterruptedException {

            long count = 0;
            BigDecimal total = BigDecimal.ZERO;

            for (Text value : values) {
                String[] parts = value.toString().split("\t");

                count += Long.parseLong(parts[0]);
                total = total.add(new BigDecimal(parts[1]));
            }

            context.write(
                    key,
                    new Text(count + "\t" + total.toPlainString())
            );
        }
    }

    public static void main(String[] args) throws Exception {

        Configuration config = new Configuration();
        config.set("mapreduce.framework.name", "local");

        Job job = Job.getInstance(config, "Event aggregation");

        job.setJarByClass(EventAggregation.class);
        job.setMapperClass(EventMapper.class);
        job.setReducerClass(EventReducer.class);

        if (Boolean.parseBoolean(args[2])) {
            job.setCombinerClass(EventReducer.class);
        }

        job.setOutputKeyClass(Text.class);
        job.setOutputValueClass(Text.class);
        job.setNumReduceTasks(1);

        FileInputFormat.addInputPath(job, new Path(args[0]));
        FileOutputFormat.setOutputPath(job, new Path(args[1]));

        System.exit(job.waitForCompletion(true) ? 0 : 1);
    }
}
