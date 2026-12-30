package com.codingful.tandem.inbox.compatibility;

import java.nio.file.Path;
import java.util.Locale;
import java.util.Set;
import org.gradle.api.DefaultTask;
import org.gradle.api.GradleException;
import org.gradle.api.Project;
import org.gradle.api.artifacts.Configuration;
import org.gradle.api.file.ConfigurableFileCollection;
import org.gradle.api.file.Directory;
import org.gradle.api.file.DirectoryProperty;
import org.gradle.api.file.RegularFileProperty;
import org.gradle.api.provider.Property;
import org.gradle.api.tasks.CacheableTask;
import org.gradle.api.tasks.Input;
import org.gradle.api.tasks.InputDirectory;
import org.gradle.api.tasks.InputFiles;
import org.gradle.api.tasks.OutputFile;
import org.gradle.api.tasks.PathSensitive;
import org.gradle.api.tasks.PathSensitivity;
import org.gradle.api.tasks.TaskAction;
import org.gradle.api.tasks.TaskProvider;

/**
 * {@code checkShippedChangesets}, and one more task per further database (LLD-release §3): every changeset the
 * baseline release's {@code tandem-inbox-jdbc} jar ships is unchanged in the working tree, and its changelog master
 * still starts with the baseline's includes. Nothing in the declared breaks accepts a difference; the file is still read, so
 * an invalid one fails this gate like every other.
 */
@CacheableTask
public abstract class CheckShippedChangesets extends DefaultTask implements BaselineGate {

    /** The module's jar at the baseline; empty when the module is not compared. */
    @InputFiles
    @PathSensitive(PathSensitivity.NONE)
    public abstract ConfigurableFileCollection getBaselineArchive();

    /** The directory of the changelog under {@code schema/}. */
    @Input
    public abstract Property<String> getDatabase();

    /** The working tree's changelog, {@code schema/<database>/changelog}. */
    @InputDirectory
    @PathSensitive(PathSensitivity.RELATIVE)
    public abstract DirectoryProperty getChangelog();

    /** The verdict, so the check stays up to date while none of its inputs changes. */
    @OutputFile
    public abstract RegularFileProperty getVerdict();

    /**
     * Registers the check in {@code tandem-inbox-jdbc}, whose baseline is already registered, as part of its
     * {@code check} and of {@code checkCompatibility}.
     *
     * @param database  the directory of the changelog under {@code schema/}
     * @param changelog the working tree's changelog directory, the one the module's jar ships
     */
    public static TaskProvider<CheckShippedChangesets> register(
            Project project, String database, Directory changelog) {
        CompatibilityBaseline baseline = CompatibilityBaseline.of(project);
        Configuration archive = baseline.configuration(CompatibilityBaseline.ARCHIVE);
        String suffix = database.equals(ShippedChangesets.FIRST_DATABASE) ? ""
                : database.substring(0, 1).toUpperCase(Locale.ROOT) + database.substring(1);
        return BaselineGate.register(project, "checkShipped" + suffix + "Changesets", CheckShippedChangesets.class,
                "Checks that every " + database + " changeset the baseline release shipped is unchanged.",
                Set.of(project.getName()),
                task -> {
            task.getBaselineArchive().from(baseline.compared(archive));
            task.getBaselineComponents().addAll(baseline.comparedComponents(archive));
            task.getDatabase().set(database);
            task.getChangelog().set(changelog);
            task.getVerdict().set(project.getLayout().getBuildDirectory()
                    .file("compatibility/shipped-" + database + "-changesets.txt"));
        });
    }

    @TaskAction
    public void check() {
        declaredBreaks();
        Path verdict = getVerdict().get().getAsFile().toPath();
        if (!compared()) {
            BaselineGate.write(verdict, notCompared() + "\n");
            return;
        }
        Path changelog = getChangelog().get().getAsFile().toPath();
        ShippedChangesets.Comparison comparison =
                ShippedChangesets.compare(getBaselineArchive().getSingleFile(), getDatabase().get(), changelog);
        if (!comparison.problems().isEmpty()) {
            throw new GradleException("Changelog of " + getModuleName().get() + " against " + getBaseline().get()
                    + " (LLD-release §3), in " + changelog + ":\n  "
                    + String.join("\n  ", comparison.problems())
                    + "\nA shipped changeset never changes, and no declaration accepts it: restore it, and put the "
                    + "schema change in a new changeset appended to the master.");
        }
        if (comparison.shipped().isEmpty()) {
            BaselineGate.write(verdict, getBaseline().get() + " shipped no " + getDatabase().get() + " changeset\n");
            return;
        }
        BaselineGate.write(verdict, "Every changeset " + getBaseline().get() + " shipped is unchanged: "
                + comparison.shipped() + "\n");
    }
}
