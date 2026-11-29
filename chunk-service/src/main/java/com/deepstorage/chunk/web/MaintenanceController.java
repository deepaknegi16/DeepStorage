package com.deepstorage.chunk.web;

import com.deepstorage.chunk.service.OrphanSweeper;
import com.deepstorage.chunk.service.SweepReport;
import org.springframework.web.bind.annotation.PostMapping;
import org.springframework.web.bind.annotation.RequestMapping;
import org.springframework.web.bind.annotation.RestController;

/**
 * Operator actions on the storage node. Internal, like the rest of this service: no
 * authentication, not to be exposed outside the deployment.
 */
@RestController
@RequestMapping("/internal/maintenance")
class MaintenanceController {

    private final OrphanSweeper sweeper;

    MaintenanceController(OrphanSweeper sweeper) {
        this.sweeper = sweeper;
    }

    /**
     * Runs an orphan sweep now and reports what it did. Always {@code 200}: a skipped sweep is a
     * result, and {@link SweepReport#reason()} says why.
     */
    @PostMapping("/sweep")
    SweepReport sweep() {
        return sweeper.sweep();
    }
}
