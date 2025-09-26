package com.example;

import java.io.IOException;

import org.apache.hadoop.conf.Configuration;
import org.apache.hadoop.fs.Path;
import org.apache.hadoop.io.DoubleWritable;
import org.apache.hadoop.io.Text;
import org.apache.hadoop.mapreduce.Job;
import org.apache.hadoop.mapreduce.Mapper;
import org.apache.hadoop.mapreduce.Reducer;
import org.apache.hadoop.mapreduce.lib.input.FileInputFormat;
import org.apache.hadoop.mapreduce.lib.output.FileOutputFormat;

public class App {

    public static class AvgMapper 
            extends Mapper<Object, Text, Text, DoubleWritable> {

        private Text categoria = new Text();
        private DoubleWritable ingresos = new DoubleWritable();

        @Override
        public void map(Object key, Text value, Context context) 
                throws IOException, InterruptedException {

            String[] fields = value.toString().split(",");

            // Ignorar cabecera del CSV
            if (fields[0].equalsIgnoreCase("price")) {
                return;
            }

            if (fields.length >= 15) {
                String categoria_campo = fields[14].trim();

                double precio = 0.0;
                double ventas = 0.0;

                try {
                    precio = Double.parseDouble(fields[9].trim());
                } catch (NumberFormatException e) {
                    return; // saltar línea inválida
                }

                String ventas_sucio = fields[8].trim().replace("sold", "").trim();

                try {
                    ventas = Double.parseDouble(ventas_sucio);
                } catch (NumberFormatException e) {
                    return; // saltar línea inválida
                }

                double total = precio * ventas;

                categoria.set(categoria_campo);
                ingresos.set(total);
                context.write(categoria, ingresos);
            }
        }
    }

    public static class AvgReducer 
            extends Reducer<Text, DoubleWritable, Text, Text> {

        @Override
        public void reduce(Text key, Iterable<DoubleWritable> values, Context context) 
                throws IOException, InterruptedException {

            double sum = 0.0;

            for (DoubleWritable val : values) {
                sum += val.get();
            }

            String ingresosFormateados = "$" + String.format("%.2f", sum);
            context.write(key, new Text(ingresosFormateados));
        }
    }

    public static void main(String[] args) throws Exception {

        if (args.length != 2) {
            System.err.println("Uso: App <input path> <output path>");
            System.exit(-1);
        }

        Configuration conf = new Configuration();
        Job job = Job.getInstance(conf, "ingresos por categoria");

        job.setJarByClass(App.class);
        job.setMapperClass(AvgMapper.class);
        job.setReducerClass(AvgReducer.class);

        // Tipos de salida del Mapper
        job.setMapOutputKeyClass(Text.class);
        job.setMapOutputValueClass(DoubleWritable.class);

        // Tipos de salida final del Reducer
        job.setOutputKeyClass(Text.class);
        job.setOutputValueClass(Text.class);

        FileInputFormat.addInputPath(job, new Path(args[0]));
        FileOutputFormat.setOutputPath(job, new Path(args[1]));

        System.exit(job.waitForCompletion(true) ? 0 : 1);
    }
}
