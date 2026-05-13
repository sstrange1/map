import java.io.IOException;

import org.apache.hadoop.conf.Configuration;
import org.apache.hadoop.fs.Path;
import org.apache.hadoop.io.Text;
import org.apache.hadoop.mapreduce.Job;
import org.apache.hadoop.mapreduce.Mapper;
import org.apache.hadoop.mapreduce.Reducer;
import org.apache.hadoop.mapreduce.lib.input.FileInputFormat;
import org.apache.hadoop.mapreduce.lib.output.FileOutputFormat;

public class Music2 {

    // Mapper Class
    public static class MusicMapper
            extends Mapper<Object, Text, Text, Text> {

        public void map(Object key, Text value, Context context)
                throws IOException, InterruptedException {

            String line = value.toString();

            // Skip header line
            if (line.startsWith("UserId"))
                return;

            String[] fields = line.split(",");

            if (fields.length == 5) {

                String trackId = fields[1];
                String radio = fields[3];
                String skip = fields[4];

                // Emit TrackId -> Radio:Skip
                context.write(
                        new Text(trackId),
                        new Text(radio + ":" + skip)
                );
            }
        }
    }

    // Reducer Class
    public static class MusicReducer
            extends Reducer<Text, Text, Text, Text> {

        public void reduce(Text key, Iterable<Text> values,
                           Context context)
                throws IOException, InterruptedException {

            int radioCount = 0;
            int skipCount = 0;

            for (Text val : values) {

                String[] data =
                        val.toString().split(":");

                int radio =
                        Integer.parseInt(data[0]);

                int skip =
                        Integer.parseInt(data[1]);

                if (radio == 1) {
                    radioCount++;
                }

                if (skip == 1) {
                    skipCount++;
                }
            }

            String result =
                    "RadioCount="
                    + radioCount
                    + ", SkipCount="
                    + skipCount;

            context.write(key,
                    new Text(result));
        }
    }

    // Driver Class
    public static void main(String[] args)
            throws Exception {

        Configuration conf =
                new Configuration();

        Job job = Job.getInstance(conf,
                "Music Radio Skip Analysis");

        job.setJarByClass(Music2.class);

        job.setMapperClass(MusicMapper.class);
        job.setReducerClass(MusicReducer.class);

        job.setOutputKeyClass(Text.class);
        job.setOutputValueClass(Text.class);

        FileInputFormat.addInputPath(job,
                new Path(args[0]));

        FileOutputFormat.setOutputPath(job,
                new Path(args[1]));

        System.exit(
                job.waitForCompletion(true)
                ? 0 : 1);
    }
}